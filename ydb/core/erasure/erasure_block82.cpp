#include "erasure_impl.h"

#include <util/system/unaligned_mem.h>

#include <array>
#include <bit>
#include <utility>

namespace NKikimr {
namespace {

constexpr size_t DataParts = 8;
constexpr size_t TotalParts = 10;
constexpr size_t Prime = 11;
constexpr size_t Rows = Prime - 1;
constexpr size_t ColumnBytes = Rows * sizeof(ui64);
constexpr size_t BlockBytes = DataParts * ColumnBytes;
constexpr ui32 DataMask = (1u << DataParts) - 1;
constexpr ui32 AllMask = (1u << TotalParts) - 1;

// Compile-time indices keep the fixed EVENODD geometry out of the inner loop.
template <size_t N, typename F>
Y_FORCE_INLINE constexpr void ForEach(F&& f) {
    [&]<size_t... I>(std::index_sequence<I...>) {
        (f(std::integral_constant<size_t, I>{}), ...);
    }(std::make_index_sequence<N>{});
}

using TBlock = std::array<std::array<ui64, Prime>, TotalParts>;
using TInput = std::array<const char*, TotalParts>;
using TOutput = std::array<char*, TotalParts>;
using TKernel = void (*)(TInput, TOutput, size_t);

template <ui32 Mask>
Y_FORCE_INLINE void Load(TBlock& block, const TInput& input) {
    ForEach<TotalParts>([&](auto column) {
        if constexpr (Mask >> column & 1) {
            ForEach<Rows>([&](auto row) {
                block[column][row] = ReadUnaligned<ui64>(input[column] + row * sizeof(ui64));
            });
        }
    });
}

template <size_t MissingA = TotalParts, size_t MissingB = TotalParts>
Y_FORCE_INLINE ui64 Horizontal(const TBlock& block, size_t row) {
    ui64 value = 0;
    ForEach<DataParts>([&](auto column) {
        if constexpr (column != MissingA && column != MissingB) {
            value ^= block[column][row];
        }
    });
    return value;
}

template <size_t Index, size_t MissingA = TotalParts, size_t MissingB = TotalParts>
Y_FORCE_INLINE ui64 Diagonal(const TBlock& block) {
    ui64 value = 0;
    ForEach<DataParts>([&](auto column) {
        constexpr size_t row = (Index + Prime - column) % Prime;
        if constexpr (column != MissingA && column != MissingB && row < Rows) {
            value ^= block[column][row];
        }
    });
    return value;
}

Y_FORCE_INLINE void Parity(TBlock& block, bool horizontal, bool diagonal) {
    if (horizontal) {
        ForEach<Rows>([&](auto row) { block[8][row] = Horizontal(block, row); });
    }
    if (diagonal) {
        const ui64 correction = Diagonal<Rows>(block);
        ForEach<Rows>([&](auto row) { block[9][row] = Diagonal<row>(block) ^ correction; });
    }
}

template <ui32 Mask>
Y_FORCE_INLINE void Store(const TBlock& block, const TOutput& output) {
    ForEach<TotalParts>([&](auto column) {
        if constexpr (Mask >> column & 1) {
            if (output[column]) {
                ForEach<Rows>([&](auto row) {
                    WriteUnaligned<ui64>(output[column] + row * sizeof(ui64), block[column][row]);
                });
            }
        }
    });
}

Y_FORCE_INLINE void Advance(TInput& input, TOutput& output) {
    for (size_t i = 0; i < TotalParts; ++i) {
        if (input[i]) {
            input[i] += ColumnBytes;
        }
        if (output[i]) {
            output[i] += ColumnBytes;
        }
    }
}

void Encode(TInput input, TOutput output, size_t blocks) {
    while (blocks--) {
        TBlock block;
        Load<DataMask>(block, input);
        Parity(block, true, true);
        Store<AllMask ^ DataMask>(block, output);
        Advance(input, output);
    }
}

// A <= B; A == B means a single missing part. Only requested outputs are stored.
template <size_t A, size_t B>
void Decode(TInput input, TOutput output, size_t blocks) {
    constexpr ui32 missing = (1u << A) | (1u << B);
    constexpr bool twoData = A < DataParts && B < DataParts && A != B;
    constexpr bool useDiagonal = twoData || (A < DataParts && B == 8);
    constexpr ui32 inputs = (DataMask & ~missing)
        | (A < DataParts && B != 8 ? 1u << 8 : 0)
        | (useDiagonal ? 1u << 9 : 0);
    while (blocks--) {
        TBlock block;
        Load<inputs>(block, input);
        if constexpr (twoData) {
            // Horizontal/diagonal syndromes contain only the two lost columns.
            // XOR of both stored parity columns gives the omitted diagonal.
            ui64 correction = 0;
            ForEach<Rows>([&](auto row) { correction ^= block[8][row] ^ block[9][row]; });
            std::array<ui64, Rows> horizontal;
            std::array<ui64, Prime> diagonal;
            ForEach<Rows>([&](auto row) { horizontal[row] = block[8][row] ^ Horizontal<A, B>(block, row); });
            ForEach<Prime>([&](auto row) {
                diagonal[row] = correction ^ Diagonal<row, A, B>(block);
                if constexpr (row < Rows) {
                    diagonal[row] ^= block[9][row];
                }
            });
            // Start at the imaginary zero row. Since Prime is prime, repeatedly
            // subtracting B-A visits all ten stored rows before returning to it.
            ui64 previous = 0;
            ForEach<Rows>([&](auto step) {
                constexpr size_t row = (Rows + Prime - (step + 1) * (B - A) % Prime) % Prime;
                block[B][row] = diagonal[(B + row) % Prime] ^ previous;
                previous = block[A][row] = horizontal[row] ^ block[B][row];
            });
        } else if constexpr (A < DataParts) {
            if constexpr (B != 8) {
                ForEach<Rows>([&](auto row) { block[A][row] = block[8][row] ^ Horizontal<A>(block, row); });
            } else {
                // With horizontal parity missing, the equation for the imaginary
                // row of A first supplies the diagonal correction.
                constexpr size_t last = (Rows + A) % Prime;
                ui64 correction = Diagonal<last, A>(block);
                if constexpr (last < Rows) {
                    correction ^= block[9][last];
                }
                ForEach<Rows>([&](auto row) {
                    constexpr size_t diagonal = (row + A) % Prime;
                    block[A][row] = correction ^ Diagonal<diagonal, A>(block);
                    if constexpr (diagonal < Rows) {
                        block[A][row] ^= block[9][diagonal];
                    }
                });
            }
        }
        if constexpr (missing & ~DataMask) {
            Parity(block, output[8] != nullptr, output[9] != nullptr);
        }
        Store<missing>(block, output);
        Advance(input, output);
    }
}

constexpr auto Decoders = [] {
    std::array<TKernel, AllMask + 1> result{};
    ForEach<TotalParts>([&](auto a) {
        ForEach<TotalParts>([&](auto b) {
            if constexpr (a <= b) {
                result[(1u << a) | (1u << b)] = &Decode<a, b>;
            }
        });
    });
    return result;
}();

// Work directly on contiguous rope spans. Only a column crossing a chunk
// boundary is copied to scratch; its payload may also be unaligned.
void Process(const std::span<const TRope> parts, ui32 inputMask, TOutput output,
        size_t offset, size_t size, TKernel kernel) {
    std::array<TRope::TConstIterator, TotalParts> iterators;
    for (size_t i = 0; i < TotalParts; ++i) {
        if (inputMask >> i & 1) {
            iterators[i] = parts[i].Begin() + offset;
        }
    }
    while (size) {
        size_t common = size;
        for (size_t i = 0; i < TotalParts; ++i) {
            if (inputMask >> i & 1) {
                common = Min(common, iterators[i].ContiguousSize());
            }
        }
        const size_t bytes = Max<size_t>(1, common / ColumnBytes) * ColumnBytes;
        std::array<std::array<char, ColumnBytes>, TotalParts> scratch;
        TInput input{};
        for (size_t i = 0; i < TotalParts; ++i) {
            if (inputMask >> i & 1) {
                auto& iter = iterators[i];
                if (iter.ContiguousSize() < ColumnBytes) {
                    iter.ExtractPlainDataAndAdvance(scratch[i].data(), ColumnBytes);
                    input[i] = scratch[i].data();
                } else {
                    input[i] = iter.ContiguousData();
                    iter += bytes;
                }
            }
        }
        kernel(input, output, bytes / ColumnBytes);
        for (char*& ptr : output) {
            if (ptr) {
                ptr += bytes;
            }
        }
        size -= bytes;
    }
}

size_t UsedSize(size_t fullSize, size_t part) {
    const size_t tail = fullSize % BlockBytes;
    return fullSize / BlockBytes * ColumnBytes
        + (part < tail / ColumnBytes ? ColumnBytes : 0)
        + (part == DataParts - 1 ? tail % ColumnBytes : 0);
}

} // namespace

bool ErasureSplitBlock82(const TRope& whole, std::span<TRope> parts,
        TErasureSplitContext* context, IRcBufAllocator* allocator) {
    Y_ABORT_UNLESS(parts.size() == TotalParts);
    const size_t partSize = (whole.size() + BlockBytes - 1) / BlockBytes * ColumnBytes;
    const size_t offset = context ? context->Offset : 0;
    Y_ABORT_UNLESS(offset <= partSize && offset % ColumnBytes == 0);
    if (context) {
        Y_ABORT_UNLESS(context->MaxSizeAtOnce && context->MaxSizeAtOnce % ColumnBytes == 0);
    }
    auto iter = whole.Begin();
    for (size_t i = 0; i < DataParts; ++i) {
        const size_t used = UsedSize(whole.size(), i);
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
    for (size_t i = DataParts; i < TotalParts; ++i) {
        if (!parts[i]) {
            parts[i] = allocator->AllocRcBuf(partSize, 0, 0);
        }
        Y_ABORT_UNLESS(parts[i].size() == partSize);
        output[i] = parts[i].GetContiguousSpanMut().data() + offset;
    }
    const size_t size = context ? Min<size_t>(partSize - offset, context->MaxSizeAtOnce) : partSize;
    Process(parts, DataMask, output, offset, size, Encode);
    if (context) {
        context->Offset += size;
        return context->Offset == partSize;
    }
    return true;
}

void ErasureRestoreBlock82(ui32 fullSize, TRope* whole, std::span<TRope> parts,
        ui32 restoreMask, ui32 offset, bool isFragment) {
    Y_ABORT_UNLESS(parts.size() == TotalParts && !(restoreMask & ~AllMask));
    Y_ABORT_UNLESS(!isFragment || !whole);
    Y_ABORT_UNLESS(offset % ColumnBytes == 0 && (isFragment || !offset));
    const size_t partSize = (size_t(fullSize) + BlockBytes - 1) / BlockBytes * ColumnBytes;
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
    for (size_t i = 0; i < TotalParts; ++i) {
        if (parts[i]) {
            available |= 1u << i;
            Y_ABORT_UNLESS(!size || size == parts[i].size());
            size = parts[i].size();
        }
    }
    Y_ABORT_UNLESS(std::popcount(available) >= int(DataParts));
    Y_ABORT_UNLESS(offset <= partSize && size % ColumnBytes == 0);
    Y_ABORT_UNLESS(isFragment ? size <= partSize - offset : size == partSize);
    const ui32 missing = AllMask ^ available;
    const ui32 requested = restoreMask & missing;
    const ui32 needed = requested | (whole ? missing & DataMask : 0);
    std::array<TRope, TotalParts> working;
    std::copy(parts.begin(), parts.end(), working.begin());
    if (needed) {
        TOutput output{};
        for (size_t i = 0; i < TotalParts; ++i) {
            if (needed >> i & 1) {
                working[i] = TRcBuf::Uninitialized(size);
                output[i] = working[i].GetContiguousSpanMut().data();
            }
        }
        Y_ABORT_UNLESS(Decoders[missing]);
        Process(parts, available, output, 0, size, Decoders[missing]);
    }
    if (whole) {
        whole->clear();
        for (size_t i = 0; i < DataParts; ++i) {
            whole->Insert(whole->End(), TRope(working[i].Begin(), working[i].Position(UsedSize(fullSize, i))));
        }
    }
    for (size_t i = 0; i < TotalParts; ++i) {
        if (requested >> i & 1) {
            parts[i] = std::move(working[i]);
        }
    }
}

} // namespace NKikimr
