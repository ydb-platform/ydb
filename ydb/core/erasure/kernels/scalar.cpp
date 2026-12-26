#include "kernels.h"

#include <util/system/unaligned_mem.h>

#include <utility>

namespace NKikimr::NErasure {
namespace {

// Compile-time indices keep the fixed EVENODD geometry out of the inner loop.
// A deliberate copy of NSimd::ForEach in simd.h, which has to be defined under the
// AVX2 target attribute and so cannot be shared with this file. Keep the two in sync.
template <size_t N, typename F>
Y_FORCE_INLINE constexpr void ForEach(F&& f) {
    // The closure itself must be inlined too, or the unrolled body becomes a call
    // that keeps the whole block in memory.
    [&]<size_t... I>(std::index_sequence<I...>) __attribute__((always_inline)) {
        (f(std::integral_constant<size_t, I>{}), ...);
    }(std::make_index_sequence<N>{});
}

template <size_t DataParts, size_t Prime>
struct TCodec {
    static_assert(DataParts <= Prime && DataParts + 2 <= std::tuple_size_v<TInput>);
    static_assert([] {
        if (Prime < 2) {
            return false;
        }
        for (size_t divisor = 2; divisor * divisor <= Prime; ++divisor) {
            if (Prime % divisor == 0) {
                return false;
            }
        }
        return true;
    }(), "EVENODD requires a prime row modulus");
    static constexpr size_t TotalParts = DataParts + 2;
    static constexpr size_t Rows = Prime - 1;
    static constexpr size_t ColumnBytes = Rows * sizeof(ui64);
    static constexpr ui32 DataMask = (1u << DataParts) - 1;
    static constexpr ui32 AllMask = (1u << TotalParts) - 1;

    using TBlock = std::array<std::array<ui64, Prime>, TotalParts>;

    // Kernels index buffers by block offset instead of advancing pointers: the
    // input/output arrays stay unmodified, so the pointers remain in registers.
    template <ui32 Mask>
    static Y_FORCE_INLINE void Load(TBlock& block, const TInput& input, size_t offset) {
        ForEach<TotalParts>([&](auto column) {
            if constexpr (Mask >> column & 1) {
                ForEach<Rows>([&](auto row) {
                    block[column][row] = ReadUnaligned<ui64>(input[column] + offset + row * sizeof(ui64));
                });
            }
        });
    }

    template <size_t MissingA = TotalParts, size_t MissingB = TotalParts>
    static Y_FORCE_INLINE ui64 Horizontal(const TBlock& block, size_t row) {
        ui64 value = 0;
        ForEach<DataParts>([&](auto column) {
            if constexpr (column != MissingA && column != MissingB) {
                value ^= block[column][row];
            }
        });
        return value;
    }

    template <size_t Index, size_t MissingA = TotalParts, size_t MissingB = TotalParts>
    static Y_FORCE_INLINE ui64 Diagonal(const TBlock& block) {
        ui64 value = 0;
        ForEach<DataParts>([&](auto column) {
            constexpr size_t row = (Index + Prime - column) % Prime;
            if constexpr (column != MissingA && column != MissingB && row < Rows) {
                value ^= block[column][row];
            }
        });
        return value;
    }

    // Which parity columns are computed is a compile-time choice (see Decode).
    template <bool horizontal, bool diagonal>
    static Y_FORCE_INLINE void Parity(TBlock& block) {
        if constexpr (horizontal) {
            ForEach<Rows>([&](auto row) { block[DataParts][row] = Horizontal(block, row); });
        }
        if constexpr (diagonal) {
            const ui64 correction = Diagonal<Rows>(block);
            ForEach<Rows>([&](auto row) { block[DataParts + 1][row] = Diagonal<row>(block) ^ correction; });
        }
    }

    // Columns in Mask are stored, skipping those whose output pointer is null.
    template <ui32 Mask>
    static Y_FORCE_INLINE void Store(const TBlock& block, const TOutput& output, size_t offset) {
        ForEach<TotalParts>([&](auto column) {
            if constexpr (Mask >> column & 1) {
                if (output[column]) {
                    ForEach<Rows>([&](auto row) {
                        WriteUnaligned<ui64>(output[column] + offset + row * sizeof(ui64), block[column][row]);
                    });
                }
            }
        });
    }

    static constexpr ui32 HorizontalBit = 1u << DataParts;
    static constexpr ui32 DiagonalBit = 1u << (DataParts + 1);

    // Which parity columns are requested is fixed per call (see Decode).
    template <bool WithHorizontal, bool WithDiagonal>
    static void EncodeLoop(TInput input, TOutput output, size_t blocks) {
        constexpr ui32 stored = (WithHorizontal ? HorizontalBit : 0) | (WithDiagonal ? DiagonalBit : 0);
        for (size_t offset = 0; blocks--; offset += ColumnBytes) {
            TBlock block;
            Load<DataMask>(block, input, offset);
            Parity<WithHorizontal, WithDiagonal>(block);
            Store<stored>(block, output, offset);
        }
    }

    static void Encode(TInput input, TOutput output, size_t blocks) {
        const bool horizontal = output[DataParts] != nullptr;
        const bool diagonal = output[DataParts + 1] != nullptr;
        if (horizontal && diagonal) {
            EncodeLoop<true, true>(input, output, blocks);
        } else if (horizontal) {
            EncodeLoop<true, false>(input, output, blocks);
        } else if (diagonal) {
            EncodeLoop<false, true>(input, output, blocks);
        }
    }

    // A <= B; A == B means a single missing part. Only requested outputs are stored.
    // Which parity columns are requested is fixed per call: select a loop with those
    // compile-time flags instead of testing the pointers for every block.
    template <size_t A, size_t B, bool WithHorizontal, bool WithDiagonal>
    static void DecodeLoop(TInput input, TOutput output, size_t blocks) {
        constexpr ui32 missing = (1u << A) | (1u << B);
        constexpr bool twoData = A < DataParts && B < DataParts && A != B;
        constexpr bool useDiagonal = twoData || (A < DataParts && B == DataParts);
        constexpr ui32 inputs = (DataMask & ~missing)
            | (A < DataParts && B != DataParts ? 1u << DataParts : 0)
            | (useDiagonal ? 1u << (DataParts + 1) : 0);
        for (size_t offset = 0; blocks--; offset += ColumnBytes) {
            TBlock block;
            Load<inputs>(block, input, offset);
            if constexpr (twoData) {
                // Horizontal/diagonal syndromes contain only the two lost columns.
                // XOR of both stored parity columns gives the omitted diagonal.
                ui64 correction = 0;
                ForEach<Rows>([&](auto row) { correction ^= block[DataParts][row] ^ block[DataParts + 1][row]; });
                std::array<ui64, Rows> horizontal;
                std::array<ui64, Prime> diagonal;
                ForEach<Rows>([&](auto row) { horizontal[row] = block[DataParts][row] ^ Horizontal<A, B>(block, row); });
                ForEach<Prime>([&](auto row) {
                    diagonal[row] = correction ^ Diagonal<row, A, B>(block);
                    if constexpr (row < Rows) {
                        diagonal[row] ^= block[DataParts + 1][row];
                    }
                });
                // Start at the imaginary zero row. Since Prime is prime, repeatedly
                // subtracting B-A visits all stored rows before returning to it.
                ui64 previous = 0;
                ForEach<Rows>([&](auto step) {
                    constexpr size_t row = (Rows + Prime - (step + 1) * (B - A) % Prime) % Prime;
                    block[B][row] = diagonal[(B + row) % Prime] ^ previous;
                    previous = block[A][row] = horizontal[row] ^ block[B][row];
                });
            } else if constexpr (A < DataParts) {
                if constexpr (B != DataParts) {
                    ForEach<Rows>([&](auto row) { block[A][row] = block[DataParts][row] ^ Horizontal<A>(block, row); });
                } else {
                    // With horizontal parity missing, the equation for the imaginary
                    // row of A first supplies the diagonal correction.
                    constexpr size_t last = (Rows + A) % Prime;
                    ui64 correction = Diagonal<last, A>(block);
                    if constexpr (last < Rows) {
                        correction ^= block[DataParts + 1][last];
                    }
                    ForEach<Rows>([&](auto row) {
                        constexpr size_t diagonal = (row + A) % Prime;
                        block[A][row] = correction ^ Diagonal<diagonal, A>(block);
                        if constexpr (diagonal < Rows) {
                            block[A][row] ^= block[DataParts + 1][diagonal];
                        }
                    });
                }
            }
            if constexpr (missing & ~DataMask) {
                Parity<WithHorizontal, WithDiagonal>(block);
            }
            // Parity outputs are stored exactly when their flag is set.
            constexpr ui32 stored = (missing & DataMask)
                | (WithHorizontal ? missing & HorizontalBit : 0)
                | (WithDiagonal ? missing & DiagonalBit : 0);
            Store<stored>(block, output, offset);
        }
    }

    template <size_t A, size_t B>
    static void Decode(TInput input, TOutput output, size_t blocks) {
        if constexpr (((1u << A) | (1u << B)) & ~DataMask) {
            const bool horizontal = output[DataParts] != nullptr;
            const bool diagonal = output[DataParts + 1] != nullptr;
            if (horizontal && diagonal) {
                DecodeLoop<A, B, true, true>(input, output, blocks);
            } else if (horizontal) {
                DecodeLoop<A, B, true, false>(input, output, blocks);
            } else if (diagonal) {
                DecodeLoop<A, B, false, true>(input, output, blocks);
            } else {
                DecodeLoop<A, B, false, false>(input, output, blocks);
            }
        } else {
            DecodeLoop<A, B, false, false>(input, output, blocks);
        }
    }

    static constexpr auto Kernels = [] {
        std::array<TKernel, AllMask + 1> result{};
        result[0] = &Encode;
        ForEach<TotalParts>([&](auto a) {
            ForEach<TotalParts>([&](auto b) {
                if constexpr (a <= b) {
                    result[(1u << a) | (1u << b)] = &Decode<a, b>;
                }
            });
        });
        return result;
    }();
};

} // namespace

TKernel GetScalarKernel(ui32 dataParts, ui32 missing) {
    if (dataParts == 4 && missing < TCodec<4, 5>::Kernels.size()) {
        return TCodec<4, 5>::Kernels[missing];
    }
    if (dataParts == 8 && missing < TCodec<8, 11>::Kernels.size()) {
        return TCodec<8, 11>::Kernels[missing];
    }
    return nullptr;
}

} // namespace NKikimr::NErasure
