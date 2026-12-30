#include <ydb/core/erasure/erasure_impl.h>
#include <ydb/core/erasure/kernels/kernels.h>

#include <library/cpp/testing/gbenchmark/benchmark.h>

#include <util/generic/yexception.h>
#include <util/random/mersenne64.h>

namespace NKikimr {
namespace {

// Each implementation maps to one explicit backend of the public API.
// Block42Optimized is the hand-unrolled block-4-2 code, Scalar the templated kernel.
enum class EImplementation { Generic, Block42Optimized, Scalar, Avx2 };

template <EImplementation Implementation>
constexpr EErasureBackend Backend = Implementation == EImplementation::Generic ? EErasureBackend::Fallback
    : Implementation == EImplementation::Block42Optimized ? EErasureBackend::Block42Optimized
    : Implementation == EImplementation::Avx2 ? EErasureBackend::Avx2 : EErasureBackend::Scalar;

// Measure the requested backend, including its production fallback. Make that
// fallback visible rather than attributing scalar timings to an AVX kernel.
template <EImplementation Implementation>
void LabelFallback(benchmark::State& state, ui32 dataParts, ui32 missing, ui32 outputs) {
    if constexpr (Implementation == EImplementation::Avx2) {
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
        ErasureSplit(CrcMode, Type, Whole, parts, nullptr, GetDefaultRcBufAllocator(), Backend<Implementation>);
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
        ErasureRestore(CrcMode, Type, Data.size(), whole, result.Parts, restoreMask, 0, false, Backend<Implementation>);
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

void SplitSizes(benchmark::internal::Benchmark* bench) {
    bench->Unit(benchmark::kMicrosecond);
    for (i64 size : BlobSizes) {
        bench->Arg(size);
    }
}

template <ui32 TotalParts>
void RestoreCases(benchmark::internal::Benchmark* bench) {
    bench->Unit(benchmark::kMicrosecond);
    // Bits 0..DataParts-1 are data; the last two bits are P0 and P1.
    constexpr ui32 data = 1;
    constexpr ui32 dataParts = TotalParts - 2;
    constexpr ui32 p0 = 1u << dataParts;
    constexpr ui32 p1 = 1u << (dataParts + 1);
    // Kernels differ by the class of the loss, not by which parts of a class are
    // lost, so one representative per class is enough for performance comparison.
    // Exhaustive coverage of every mask belongs to the unit tests.
    constexpr std::array<ui32, 6> classes = {
        data,               // one data part: horizontal parity
        data | 2,           // two data parts: syndromes and recurrence
        data | p0,          // data and P0: diagonal parity
        data | p1,          // data and P1: horizontal parity
        p0 | p1,            // both parities: plain encode
        p0,                 // one parity
    };
    for (i64 size : BlobSizes) {
        bench->Args({size, 0, 0, 1}); // No missing parts: assemble the whole blob.
        for (ui32 missing : classes) {
            bench->Args({size, missing, missing, 0}); // Restore exactly the lost parts.
            bench->Args({size, missing, 0, 1});       // Only the whole blob.
            bench->Args({size, missing, missing, 1}); // Lost parts and the whole blob.
            if (size == (64 << 10)) {
                // Restoring only part of what is lost, once per class.
                for (ui32 output = (missing - 1) & missing; output; output = (output - 1) & missing) {
                    bench->Args({size, missing, output, 0});
                }
            }
        }
    }
}

// B42/B82 identify the scheme; R is Restore, with arguments
// blob bytes / missing mask / restore mask / whole.

BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Generic)
    ->Name("B42/Generic/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Generic)
    ->Name("B42/Generic/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Generic)
    ->Name("B82/Generic/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Generic)
    ->Name("B82/Generic/R")->Apply(RestoreCases<10>);

BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Block42Optimized)
    ->Name("B42/Block42Optimized/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Block42Optimized)
    ->Name("B42/Block42Optimized/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Scalar)
    ->Name("B42/Scalar/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Scalar)
    ->Name("B42/Scalar/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Scalar)
    ->Name("B82/Scalar/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Scalar)
    ->Name("B82/Scalar/R")->Apply(RestoreCases<10>);

BENCHMARK_TEMPLATE(Split, TErasureType::Erasure4Plus2Block, EImplementation::Avx2)
    ->Name("B42/Avx2/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure4Plus2Block, EImplementation::Avx2)
    ->Name("B42/Avx2/R")->Apply(RestoreCases<6>);
BENCHMARK_TEMPLATE(Split, TErasureType::Erasure8Plus2Block, EImplementation::Avx2)
    ->Name("B82/Avx2/Split")->Apply(SplitSizes);
BENCHMARK_TEMPLATE(Restore, TErasureType::Erasure8Plus2Block, EImplementation::Avx2)
    ->Name("B82/Avx2/R")->Apply(RestoreCases<10>);

} // namespace
} // namespace NKikimr
