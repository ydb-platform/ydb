#include <ydb/core/erasure/erasure_impl.h>
#include <ydb/core/erasure/kernels/kernels.h>

#include <library/cpp/testing/gbenchmark/benchmark.h>

#include <util/generic/yexception.h>
#include <util/random/mersenne64.h>

namespace NKikimr {
namespace {

// Scalar uses the public API (expanded formulas for 4+2). ScalarKernel uses
// the common block API with the templated scalar kernel for comparison.
enum class EImplementation { Generic, Scalar, Avx2, Avx512, ScalarKernel };

template <EImplementation Implementation>
constexpr EErasureBackend Backend = Implementation == EImplementation::Avx2 ? EErasureBackend::Avx2
    : Implementation == EImplementation::Avx512 ? EErasureBackend::Avx512 : EErasureBackend::Scalar;

// Measure the requested backend, including its production fallback. Make that
// fallback visible rather than attributing scalar timings to an AVX kernel.
template <EImplementation Implementation>
void LabelFallback(benchmark::State& state, ui32 dataParts, ui32 missing, ui32 outputs) {
    if constexpr (Implementation == EImplementation::Avx2 || Implementation == EImplementation::Avx512) {
        if (outputs && !NErasure::GetSimdKernel(Backend<Implementation>, dataParts, missing, outputs)) {
            state.SetLabel("scalar fallback");
        }
    }
}

constexpr auto CrcMode = TErasureType::CrcModeNone;
constexpr std::array<i64, 4> BlobSizes = {4 << 10, 64 << 10, 1 << 20, 4 << 20};

TRope CopyToRope(const TString& data) {
    TRope result(TRcBuf::Uninitialized(data.size()));
    if (!data.empty()) {
        memcpy(result.GetContiguousSpanMut().data(), data.data(), data.size());
    }
    return result;
}

template <TErasureType::EErasureSpecies Species>
struct TFixture {
    static constexpr ui32 DataParts = Species == TErasureType::Erasure4Plus2Block ? 4 : 8;
    static constexpr ui32 TotalParts = DataParts + 2;
    using TParts = std::array<TRope, TotalParts>;

    const TErasureType Type{Species};
    TString Data;
    TRope Whole;
    std::array<TString, TotalParts> ExpectedParts;
    TParts Encoded;

    explicit TFixture(size_t size)
        : Data(TString::Uninitialized(size))
    {
        NPrivate::TMersenne64 random(82011);
        for (char& byte : Data) {
            byte = random.GenRand();
        }
        Whole = CopyToRope(Data);

        TDataPartSet reference;
        Type.SplitData(CrcMode, Whole, reference);
        for (ui32 i = 0; i < TotalParts; ++i) {
            ExpectedParts[i] = reference.Parts[i].OwnedString.ConvertToString();
            Encoded[i] = CopyToRope(ExpectedParts[i]);
        }
    }

    template <EImplementation Implementation>
    TParts Split() const {
        TParts parts;
        if constexpr (Implementation == EImplementation::Generic) {
            ErasureSplitFallback(CrcMode, Type, Whole, parts);
        } else if constexpr (Implementation == EImplementation::ScalarKernel) {
            ErasureSplitBlock(Type, Whole, parts, nullptr, GetDefaultRcBufAllocator(), EErasureBackend::Scalar);
        } else {
            ErasureSplit(CrcMode, Type, Whole, parts, nullptr, GetDefaultRcBufAllocator(), Backend<Implementation>);
        }
        return parts;
    }

    TParts RestoreInput(ui32 missing) const {
        TParts parts;
        for (ui32 i = 0; i < TotalParts; ++i) {
            if (!(missing >> i & 1)) {
                parts[i] = Encoded[i];
            }
        }
        return parts;
    }

    struct TRestored {
        TParts Parts;
        TRope Whole;
    };

    template <EImplementation Implementation>
    TRestored Restore(const TParts& input, ui32 restoreMask, bool needWhole) const {
        TRestored result{input, {}};
        auto* whole = needWhole ? &result.Whole : nullptr;
        if constexpr (Implementation == EImplementation::Generic) {
            ErasureRestoreFallback(CrcMode, Type, Data.size(), whole, result.Parts, restoreMask);
        } else if constexpr (Implementation == EImplementation::ScalarKernel) {
            ErasureRestoreBlock(Type, Data.size(), whole, result.Parts, restoreMask, 0, false, EErasureBackend::Scalar);
        } else {
            ErasureRestore(CrcMode, Type, Data.size(), whole, result.Parts, restoreMask, 0, false, Backend<Implementation>);
        }
        return result;
    }

    void CheckRestore(const TRestored& result, ui32 missing, ui32 restoreMask, bool needWhole) const {
        if (needWhole) {
            CheckWhole(result.Whole);
        }
        for (ui32 i = 0; i < TotalParts; ++i) {
            if ((restoreMask >> i & 1) || !(missing >> i & 1)) {
                Y_ENSURE(result.Parts[i].ConvertToString() == ExpectedParts[i], "Restore mismatch in part " << i);
            }
        }
    }

    void CheckSplit(const TParts& parts) const {
        for (ui32 i = 0; i < TotalParts; ++i) {
            Y_ENSURE(parts[i].ConvertToString() == ExpectedParts[i], "Split mismatch in part " << i);
        }
    }

    void CheckWhole(const TRope& whole) const {
        Y_ENSURE(whole.ConvertToString() == Data, "Restored blob mismatch");
    }

    void CheckInputs() const {
        Y_ENSURE(Whole.ConvertToString() == Data, "Split modified its input");
        CheckSplit(Encoded);
    }
};

template <TErasureType::EErasureSpecies Species, EImplementation Implementation>
void Split(benchmark::State& state) {
    constexpr ui32 dataParts = TFixture<Species>::DataParts;
    LabelFallback<Implementation>(state, dataParts, 0, 3u << dataParts);
    const TFixture<Species> fixture(state.range(0));
    fixture.CheckSplit(fixture.template Split<Implementation>());

    for (auto _ : state) {
        auto parts = fixture.template Split<Implementation>();
        benchmark::DoNotOptimize(parts);
        benchmark::ClobberMemory();
    }

    fixture.CheckSplit(fixture.template Split<Implementation>());
    fixture.CheckInputs();
    state.SetBytesProcessed(state.iterations() * fixture.Data.size());
    state.SetItemsProcessed(state.iterations());
}

template <TErasureType::EErasureSpecies Species, EImplementation Implementation>
void Restore(benchmark::State& state) {
    const ui32 missing = state.range(1);
    const ui32 restoreMask = state.range(2);
    const bool needWhole = state.range(3);
    constexpr ui32 dataParts = TFixture<Species>::DataParts;
    const ui32 needed = restoreMask | (needWhole ? missing & ((1u << dataParts) - 1) : 0);
    LabelFallback<Implementation>(state, dataParts, missing, needed);
    const TFixture<Species> fixture(state.range(0));
    const auto input = fixture.RestoreInput(missing);
    const auto restore = [&] { return fixture.template Restore<Implementation>(input, restoreMask, needWhole); };
    fixture.CheckRestore(restore(), missing, restoreMask, needWhole);

    for (auto _ : state) {
        auto result = restore();
        benchmark::DoNotOptimize(result);
        benchmark::ClobberMemory();
    }

    fixture.CheckRestore(restore(), missing, restoreMask, needWhole);
    fixture.CheckInputs();
    state.SetBytesProcessed(state.iterations() * fixture.Data.size());
    state.SetItemsProcessed(state.iterations());
}

void SplitSizes(benchmark::Benchmark* bench) {
    bench->Unit(benchmark::kMicrosecond);
    for (i64 size : BlobSizes) {
        bench->Arg(size);
    }
}

template <ui32 TotalParts>
void RestoreCases(benchmark::Benchmark* bench) {
    bench->Unit(benchmark::kMicrosecond);
    for (i64 size : BlobSizes) {
        bench->Args({size, 0, 0, 1}); // No missing parts: assemble the whole blob.
        for (ui32 first = 0; first < TotalParts; ++first) {
            for (ui32 second = 0; second <= first; ++second) {
                const ui32 missing = (1u << first) | (1u << second);
                // Bits 0..DataParts-1 are data; the last two bits are P0 and P1.
                // Every subset is a distinct requested output. Requesting only
                // already available parts would add no work, so omit those bits.
                ui32 output = missing;
                for (;;) {
                    if (output) {
                        bench->Args({size, missing, output, 0});
                    }
                    bench->Args({size, missing, output, 1});
                    if (!output) {
                        break;
                    }
                    output = (output - 1) & missing;
                }
            }
        }
    }
}

// B42/B82 identify the scheme; R is Restore, with arguments
// blob bytes / missing mask / restore mask / whole. The standalone binary has
// all cases; ya tests build one suite per implementation to keep the runner's
// combined --benchmark_filter argument below Linux's 128 KiB limit.

#if !defined(ERASURE_BENCHMARK_IMPLEMENTATION) || ERASURE_BENCHMARK_IMPLEMENTATION == 0
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Generic)
    ->Name("B42/Generic/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Generic)
    ->Name("B42/Generic/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Generic)
    ->Name("B82/Generic/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Generic)
    ->Name("B82/Generic/R")->Apply(RestoreCases<10>);
#endif

#if !defined(ERASURE_BENCHMARK_IMPLEMENTATION) || ERASURE_BENCHMARK_IMPLEMENTATION == 1
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Scalar)
    ->Name("B42/Scalar/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Scalar)
    ->Name("B42/Scalar/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Scalar)
    ->Name("B82/Scalar/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Scalar)
    ->Name("B82/Scalar/R")->Apply(RestoreCases<10>);
#endif

#if !defined(ERASURE_BENCHMARK_IMPLEMENTATION) || ERASURE_BENCHMARK_IMPLEMENTATION == 2
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Avx2)
    ->Name("B42/Avx2/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Avx2)
    ->Name("B42/Avx2/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Avx2)
    ->Name("B82/Avx2/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Avx2)
    ->Name("B82/Avx2/R")->Apply(RestoreCases<10>);
#endif

#if !defined(ERASURE_BENCHMARK_IMPLEMENTATION) || ERASURE_BENCHMARK_IMPLEMENTATION == 3
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Avx512)
    ->Name("B42/Avx512/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Avx512)
    ->Name("B42/Avx512/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Avx512)
    ->Name("B82/Avx512/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Avx512)
    ->Name("B82/Avx512/R")->Apply(RestoreCases<10>);
#endif

#if !defined(ERASURE_BENCHMARK_IMPLEMENTATION) || ERASURE_BENCHMARK_IMPLEMENTATION == 4
// B82/Scalar already uses the templated kernel through the common block API.
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::ScalarKernel)
    ->Name("B42/ScalarKernel/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::ScalarKernel)
    ->Name("B42/ScalarKernel/R")->Apply(RestoreCases<6>);
#endif

} // namespace
} // namespace NKikimr
