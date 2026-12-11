#include "erasure_impl.h"
#include "kernels/kernels.h"

#include <array>
#include <bit>

namespace NKikimr {
namespace {

// Kernels currently implement two-parity EVENODD. Other block codes keep
// their existing scalar algorithm; data-part count alone does not identify it.
NErasure::TKernel GetBlockKernel(TErasureType erasure, EErasureBackend backend, ui32 missing, ui32 outputs) {
    return erasure.ParityParts() == 2
        ? NErasure::GetKernel(backend, erasure.DataParts(), missing, outputs)
        : nullptr;
}

using NErasure::TOutput;

} // namespace

bool ErasureSplitBlock(TErasureType erasure, const TRope& whole, std::span<TRope> parts,
        TErasureSplitContext* context, IRcBufAllocator* allocator, EErasureBackend backend) {
    Y_ABORT_UNLESS(erasure.ErasureFamily() == TErasureType::ErasureParityBlock);
    const ui32 dataParts = erasure.DataParts();
    const ui32 totalParts = erasure.TotalPartCount();
    Y_ABORT_UNLESS(parts.size() == totalParts);
    const ui32 dataMask = (1u << dataParts) - 1;
    const ui32 allMask = (1u << totalParts) - 1;
    const auto kernel = GetBlockKernel(erasure, backend, 0, allMask ^ dataMask);
    if (!kernel) {
        return ErasureSplitFallback(TErasureType::CrcModeNone, erasure, whole, parts);
    }
    Y_ABORT_UNLESS(totalParts <= NErasure::MaxParts);
    const size_t columnBytes = erasure.MinimalBlockSize() / dataParts;
    Y_ABORT_UNLESS(columnBytes && columnBytes <= NErasure::MaxColumnBytes);
    const size_t partSize = erasure.PartUserSize(whole.size());
    const size_t offset = context ? context->Offset : 0;
    Y_ABORT_UNLESS(offset <= partSize && offset % columnBytes == 0);
    if (context) {
        Y_ABORT_UNLESS(context->MaxSizeAtOnce && context->MaxSizeAtOnce % columnBytes == 0);
    }
    auto iter = whole.Begin();
    for (size_t i = 0; i < dataParts; ++i) {
        const size_t used = erasure.BlockSplitPartUsedSize(whole.size(), i);
        auto next = iter + used;
        if (!parts[i]) {
            parts[i] = TRope(iter, next);
            if (const size_t padding = partSize - used) {
                auto zero = allocator->AllocRcBuf(padding, 0, 0);
                memset(zero.GetDataMut(), 0, padding);
                parts[i].Insert(parts[i].End(), std::move(zero));
            }
        }
        Y_ABORT_UNLESS(parts[i].size() == partSize);
        iter = next;
    }
    if (!partSize) {
        return true;
    }
    TOutput output{};
    for (size_t i = dataParts; i < totalParts; ++i) {
        if (!parts[i]) {
            parts[i] = allocator->AllocRcBuf(partSize, 0, 0);
        }
        Y_ABORT_UNLESS(parts[i].size() == partSize);
        output[i] = parts[i].GetContiguousSpanMut().data() + offset;
    }
    const size_t size = context ? Min<size_t>(partSize - offset, context->MaxSizeAtOnce) : partSize;
    NErasure::Process(parts, dataMask, output, offset, size, columnBytes, kernel);
    if (context) {
        context->Offset += size;
        return context->Offset == partSize;
    }
    return true;
}

void ErasureRestoreBlock(TErasureType erasure, ui32 fullSize, TRope* whole, std::span<TRope> parts,
        ui32 restoreMask, ui32 offset, bool isFragment, EErasureBackend backend) {
    Y_ABORT_UNLESS(erasure.ErasureFamily() == TErasureType::ErasureParityBlock);
    if (erasure.ParityParts() != 2) {
        ErasureRestoreFallback(TErasureType::CrcModeNone, erasure, fullSize, whole, parts, restoreMask, offset, isFragment);
        return;
    }
    const ui32 dataParts = erasure.DataParts();
    const ui32 totalParts = erasure.TotalPartCount();
    const ui32 dataMask = (1u << dataParts) - 1;
    const ui32 allMask = (1u << totalParts) - 1;
    const size_t columnBytes = erasure.MinimalBlockSize() / dataParts;
    Y_ABORT_UNLESS(parts.size() == totalParts && !(restoreMask & ~allMask));
    Y_ABORT_UNLESS(!isFragment || !whole);
    Y_ABORT_UNLESS(offset % columnBytes == 0 && (isFragment || !offset));
    const size_t partSize = erasure.PartUserSize(fullSize);
    if (!partSize) {
        Y_ABORT_UNLESS(!offset);
        for (const auto& part : parts) {
            Y_ABORT_UNLESS(part.empty());
        }
        if (whole) {
            whole->clear();
        }
        return;
    }
    ui32 available = 0;
    size_t size = 0;
    for (size_t i = 0; i < totalParts; ++i) {
        if (parts[i]) {
            available |= 1u << i;
            Y_ABORT_UNLESS(!size || size == parts[i].size());
            size = parts[i].size();
        }
    }
    Y_ABORT_UNLESS(std::popcount(available) >= int(dataParts));
    Y_ABORT_UNLESS(offset <= partSize && size % columnBytes == 0);
    Y_ABORT_UNLESS(isFragment ? size <= partSize - offset : size == partSize);
    const ui32 missing = allMask ^ available;
    const ui32 requested = restoreMask & missing;
    const ui32 needed = requested | (whole ? missing & dataMask : 0);
    const auto kernel = needed ? GetBlockKernel(erasure, backend, missing, needed) : nullptr;
    if (needed && !kernel) {
        ErasureRestoreFallback(TErasureType::CrcModeNone, erasure, fullSize, whole, parts, restoreMask, offset, isFragment);
        return;
    }
    Y_ABORT_UNLESS(totalParts <= NErasure::MaxParts);
    Y_ABORT_UNLESS(columnBytes && columnBytes <= NErasure::MaxColumnBytes);
    std::array<TRope, NErasure::MaxParts> working;
    std::copy(parts.begin(), parts.end(), working.begin());
    if (needed) {
        TOutput output{};
        for (size_t i = 0; i < totalParts; ++i) {
            if (needed >> i & 1) {
                working[i] = TRcBuf::Uninitialized(size);
                output[i] = working[i].GetContiguousSpanMut().data();
            }
        }
        NErasure::Process(parts, available, output, 0, size, columnBytes, kernel);
    }
    if (whole) {
        whole->clear();
        for (size_t i = 0; i < dataParts; ++i) {
            whole->Insert(whole->End(), TRope(working[i].Begin(), working[i].Position(erasure.BlockSplitPartUsedSize(fullSize, i))));
        }
    }
    for (size_t i = 0; i < totalParts; ++i) {
        if (requested >> i & 1) {
            parts[i] = std::move(working[i]);
        }
    }
}

} // namespace NKikimr
