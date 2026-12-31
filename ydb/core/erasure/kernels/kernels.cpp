#include "kernels.h"

namespace NKikimr::NErasure {

TKernel GetSimdKernel(EErasureBackend backend, ui32 dataParts, ui32 missing, ui32 outputs) {
    switch (backend) {
        case EErasureBackend::Avx2:
            return GetAvx2Kernel(dataParts, missing, outputs);
        case EErasureBackend::Default:
        case EErasureBackend::Fallback:
        case EErasureBackend::Block42Optimized:
        case EErasureBackend::Scalar:
            break;
    }
    return nullptr;
}

TKernel GetKernel(EErasureBackend backend, ui32 dataParts, ui32 missing, ui32 outputs) {
    const auto kernel = GetSimdKernel(backend, dataParts, missing, outputs);
    return kernel ? kernel : GetScalarKernel(dataParts, missing);
}

// Work directly on contiguous rope spans. Only a column crossing a chunk
// boundary is copied to scratch; its payload may also be unaligned.
void Process(const std::span<const TRope> parts, ui32 inputMask, TOutput output,
        size_t offset, size_t size, size_t columnBytes, TKernel kernel) {
    // Fast path: every input is a single contiguous chunk, so one kernel call
    // covers the whole range without iterators or scratch columns.
    if (size % columnBytes == 0) {
        TInput input{};
        bool contiguous = true;
        for (size_t i = 0; i < MaxParts && contiguous; ++i) {
            if (inputMask >> i & 1) {
                const TRope& part = parts[i];
                if (part.size() >= offset + size && size && part.IsContiguous()) {
                    input[i] = part.Begin().ContiguousData() + offset;
                } else {
                    contiguous = false;
                }
            }
        }
        if (contiguous && size) {
            kernel(input, output, size / columnBytes);
            return;
        }
    }
    std::array<TRope::TConstIterator, MaxParts> iterators;
    for (size_t i = 0; i < MaxParts; ++i) {
        if (inputMask >> i & 1) {
            iterators[i] = parts[i].Begin() + offset;
        }
    }
    while (size) {
        size_t common = size;
        for (size_t i = 0; i < MaxParts; ++i) {
            if (inputMask >> i & 1) {
                common = Min(common, iterators[i].ContiguousSize());
            }
        }
        const size_t bytes = Max<size_t>(1, common / columnBytes) * columnBytes;
        std::array<std::array<char, MaxColumnBytes>, MaxParts> scratch;
        TInput input{};
        for (size_t i = 0; i < MaxParts; ++i) {
            if (inputMask >> i & 1) {
                auto& iter = iterators[i];
                if (iter.ContiguousSize() < columnBytes) {
                    iter.ExtractPlainDataAndAdvance(scratch[i].data(), columnBytes);
                    input[i] = scratch[i].data();
                } else {
                    input[i] = iter.ContiguousData();
                    iter += bytes;
                }
            }
        }
        kernel(input, output, bytes / columnBytes);
        for (char*& ptr : output) {
            if (ptr) {
                ptr += bytes;
            }
        }
        size -= bytes;
    }
}

} // namespace NKikimr::NErasure
