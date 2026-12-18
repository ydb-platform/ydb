#pragma once

#include "kernels.h"

#include <utility>

// Include under the caller's ISA target attribute: the codec instantiates
// vector operations supplied by TCol without runtime ISA dispatch.
namespace NKikimr::NErasure::NSimd {

// Calls f(std::integral_constant<size_t, 0..N-1>) with every index a compile-time
// constant. A deliberate copy of ForEach in scalar.cpp: this header is included
// under the AVX2 target attribute, so the closure below must be defined here to
// inherit it. Keep the two in sync.
template <size_t N, typename F>
Y_FORCE_INLINE constexpr void ForEach(F&& f) {
    // The closure must be inlined too, or the unrolled body becomes a call that
    // keeps the whole block in memory.
    [&]<size_t... I>(std::index_sequence<I...>) __attribute__((always_inline)) {
        (f(std::integral_constant<size_t, I>{}), ...);
    }(std::make_index_sequence<N>{});
}

template <size_t DataParts, typename TCol>
struct TCodec {
    static constexpr size_t Prime = DataParts == 4 ? 5 : 11;
    static constexpr size_t Rows = Prime - 1;
    static constexpr size_t TotalParts = DataParts + 2;
    static constexpr ui32 DataMask = (1u << DataParts) - 1;
    static constexpr ui32 AllMask = (1u << TotalParts) - 1;
    using TBlock = std::array<TCol, TotalParts>;

    template <size_t A = TotalParts, size_t B = TotalParts>
    static Y_FORCE_INLINE TCol Horizontal(const TBlock& block) {
        auto value = TCol::Zero();
        ForEach<DataParts>([&](auto column) {
            if constexpr (column != A && column != B) {
                value ^= block[column];
            }
        });
        return value;
    }

    template <size_t A = TotalParts, size_t B = TotalParts>
    static Y_FORCE_INLINE TCol Diagonal(const TBlock& block) {
        auto value = TCol::Zero();
        ForEach<DataParts>([&](auto column) {
            if constexpr (column != A && column != B) {
                value ^= block[column].template Rotate<column>();
            }
        });
        return value;
    }

    // A == B selects one missing part; A == TotalParts selects encoding.
    template <size_t A, size_t B>
    static void Run(TInput input, TOutput output, size_t blocks) {
        // Which optional parity outputs are requested is fixed for the whole call.
        constexpr bool canH = (A == TotalParts || A == DataParts || B == DataParts);
        constexpr bool canD = (A == TotalParts || A == DataParts + 1 || B == DataParts + 1);
        const bool wantH = canH && output[DataParts];
        const bool wantD = canD && output[DataParts + 1];
        if constexpr (canH || canD) {
            if (wantH && wantD) {
                return RunImpl<A, B, true, true>(input, output, blocks);
            } else if (wantH) {
                return RunImpl<A, B, true, false>(input, output, blocks);
            } else if (wantD) {
                return RunImpl<A, B, false, true>(input, output, blocks);
            }
        }
        RunImpl<A, B, false, false>(input, output, blocks);
    }

    template <size_t A, size_t B, bool WithHorizontal, bool WithDiagonal>
    static Y_NO_INLINE void RunImpl(const TInput& input, const TOutput& output, size_t blocks) {
        constexpr bool encode = A == TotalParts;
        constexpr ui32 missing = encode ? AllMask ^ DataMask : (1u << A) | (1u << B);
        constexpr bool twoData = A < DataParts && B < DataParts && A != B;
        constexpr bool useDiagonal = twoData || (A < DataParts && B == DataParts);
        constexpr ui32 inputs = (DataMask & ~missing)
            | (A < DataParts && B != DataParts ? 1u << DataParts : 0)
            | (useDiagonal ? 1u << (DataParts + 1) : 0);
        constexpr size_t ColumnBytes = Rows * sizeof(ui64);
        for (size_t offset = 0; blocks--; offset += ColumnBytes) {
            TBlock block;
            ForEach<TotalParts>([&](auto column) __attribute__((always_inline)) {
                if constexpr (inputs >> column & 1) {
                    block[column] = TCol::Load(input[column] + offset);
                }
            });
            if constexpr (twoData) {
                const auto correction = (block[DataParts] ^ block[DataParts + 1]).Sum();
                const auto horizontal = block[DataParts] ^ Horizontal<A, B>(block);
                const auto diagonal = block[DataParts + 1] ^ Diagonal<A, B>(block) ^ correction;
                // The scalar recurrence is A[r] = H[r] ^ D[(B+r)%p] ^ A[r+B-A].
                // Permute into recurrence order, then compute its prefix XOR
                // in log2(Rows) vector steps and permute back to row order.
                auto values = horizontal.template Permute<[](size_t step) {
                    return step < Rows ? int((Rows + Prime - (step + 1) * (B - A) % Prime) % Prime) : -1;
                }>() ^ diagonal.template Permute<[](size_t step) {
                    return step < Rows ? int((Rows + Prime - (step + 1) * (B - A) % Prime + B) % Prime) : -1;
                }>();
                ForEach<Prime == 5 ? 2 : 4>([&](auto bit) {
                    values ^= values.template ShiftRight<size_t(1) << bit>();
                });
                block[A] = values.template Permute<[](size_t row) {
                    for (size_t step = 0; step < Rows; ++step) {
                        if ((Rows + Prime - (step + 1) * (B - A) % Prime) % Prime == row) {
                            return int(step);
                        }
                    }
                    return -1;
                }>();
                block[B] = block[A] ^ horizontal;
            } else if constexpr (A < DataParts) {
                if constexpr (B != DataParts) {
                    block[A] = block[DataParts] ^ Horizontal<A>(block);
                } else {
                    const auto diagonal = block[DataParts + 1] ^ Diagonal<A>(block);
                    const auto correction = diagonal.template Broadcast<(Rows + A) % Prime>();
                    block[A] = (diagonal ^ correction).template Permute<[](size_t row) {
                        return int((row + A) % Prime);
                    }>();
                }
            }
            if constexpr (WithHorizontal && (missing >> DataParts & 1)) {
                block[DataParts] = Horizontal(block);
            }
            if constexpr (WithDiagonal && (missing >> (DataParts + 1) & 1)) {
                const auto diagonal = Diagonal(block);
                block[DataParts + 1] = diagonal ^ diagonal.template Broadcast<Rows>();
            }
            ForEach<TotalParts>([&](auto column) __attribute__((always_inline)) {
                if constexpr (missing >> column & 1) {
                    if constexpr (column < DataParts) {
                        if (output[column]) {
                            block[column].Store(output[column] + offset);
                        }
                    } else if constexpr (column == DataParts ? WithHorizontal : WithDiagonal) {
                        block[column].Store(output[column] + offset);
                    }
                }
            });
        }
    }

    static constexpr auto Kernels = [] {
        std::array<TKernel, AllMask + 1> result{};
        result[0] = &Run<TotalParts, TotalParts>;
        ForEach<TotalParts>([&](auto a) {
            ForEach<TotalParts>([&](auto b) {
                if constexpr (a <= b) {
                    result[(1u << a) | (1u << b)] = &Run<a, b>;
                }
            });
        });
        return result;
    }();
};


} // namespace NKikimr::NErasure::NSimd
