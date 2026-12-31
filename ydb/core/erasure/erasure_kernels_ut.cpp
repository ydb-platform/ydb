#include "kernels/kernels.h"
#include "erasure_impl.h"
#include "ut_util.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/cpu_id.h>

#include <memory>

namespace NKikimr {
namespace {

using TGetKernel = NErasure::TKernel (*)(ui32, ui32, ui32);

constexpr auto Backends = std::to_array<EErasureBackend>({
    EErasureBackend::Default, EErasureBackend::Fallback, EErasureBackend::Block42Optimized,
    EErasureBackend::Scalar, EErasureBackend::Avx2,
});

TRope Fragmented(const TString& data) {
    TRope result;
    for (size_t pos = 0; pos < data.size();) {
        const size_t size = Min<size_t>(1 + pos % 97, data.size() - pos);
        result.Insert(result.End(), TRope(data.substr(pos, size)));
        pos += size;
    }
    return result;
}

// contiguous: every input is a single chunk, which lets the kernels take the
// zero-copy fast path (whole buffers, nonzero offsets) instead of rope iteration.
void CheckApi(EErasureBackend backend, TErasureType type, ui32 size, TErasureType::ECrcMode crc,
        bool commonBlock = false, bool contiguous = false) {
    const auto makeRope = [contiguous](const TString& s) { return contiguous ? TRope(s) : Fragmented(s); };
    UNIT_ASSERT(!commonBlock || crc == TErasureType::CrcModeNone);
    NPrivate::TMersenne64 random(82011);
    const TString data = GenerateRandomString(random, size);
    const ui32 count = type.TotalPartCount();
    const ui32 columnBytes = type.MinimalBlockSize() / type.DataParts();
    TDataPartSet reference;
    type.SplitData(crc, data, reference);
    std::array<TString, 10> expected;
    for (ui32 part = 0; part < count; ++part) {
        expected[part] = reference.Parts[part].OwnedString.ConvertToString();
    }

    const TRope input = makeRope(data);
    // step 0: one call, otherwise the number of columns per call.
    for (ui32 step : {0u, 1u, 3u}) {
        const bool incremental = step;
        std::array<TRope, 10> storage;
        std::span<TRope> parts(storage.data(), count);
        auto context = TErasureSplitContext::Init(columnBytes * (step ? step : 1));
        ui32 calls = 0;
        const auto split = [&] {
            return commonBlock
                ? ErasureSplitBlock(type, input, parts, incremental ? &context : nullptr,
                    GetDefaultRcBufAllocator(), backend)
                : ErasureSplit(crc, type, input, parts, incremental ? &context : nullptr,
                    GetDefaultRcBufAllocator(), backend);
        };
        while (!split()) {
            UNIT_ASSERT(++calls <= size / type.MinimalBlockSize() + 1);
        }
        for (ui32 part = 0; part < count; ++part) {
            UNIT_ASSERT_VALUES_EQUAL(parts[part].ConvertToString(), expected[part]);
        }
        UNIT_ASSERT_VALUES_EQUAL(input.ConvertToString(), data);
    }

    TVector<ui32> losses{0};
    for (ui32 a = 0; a < count; ++a) {
        for (ui32 b = 0; b <= a; ++b) {
            losses.push_back((1u << a) | (1u << b));
        }
    }
    for (ui32 missing : losses) {
        ui32 outputs = missing;
        for (;;) {
            for (bool whole : {false, true}) {
                // The generic implementation rejects a restore that asks for nothing.
                if (!outputs && !whole && ResolveErasureBackend(crc, type, backend) == EErasureBackend::Fallback) {
                    continue;
                }
                for (bool fragment : {false, true}) {
                    if (fragment && (whole || crc != TErasureType::CrcModeNone
                            || expected[0].size() < 3 * columnBytes)) {
                        continue;
                    }
                    const ui32 offset = fragment ? columnBytes : 0;
                    const ui32 length = fragment ? 2 * columnBytes : expected[0].size();
                    std::array<TRope, 10> storage;
                    std::span<TRope> parts(storage.data(), count);
                    for (ui32 part = 0; part < count; ++part) {
                        if (!(missing >> part & 1)) {
                            parts[part] = makeRope(expected[part].substr(offset, length));
                        }
                    }
                    TRope restored(TString("stale output"));
                    if (commonBlock) {
                        ErasureRestoreBlock(type, size, whole ? &restored : nullptr, parts,
                            outputs, offset, fragment, backend);
                    } else {
                        ErasureRestore(crc, type, size, whole ? &restored : nullptr, parts,
                            outputs, offset, fragment, backend);
                    }
                    if (whole) {
                        UNIT_ASSERT_VALUES_EQUAL(restored.ConvertToString(), data);
                    }
                    for (ui32 part = 0; part < count; ++part) {
                        if ((outputs >> part & 1) || !(missing >> part & 1)) {
                            UNIT_ASSERT_VALUES_EQUAL_C(parts[part].ConvertToString(),
                                expected[part].substr(offset, length),
                                "missing=" << missing << " outputs=" << outputs << " part=" << part);
                        } else if (commonBlock) {
                            UNIT_ASSERT(parts[part].empty());
                        }
                    }
                }
            }
            if (!outputs) {
                break;
            }
            outputs = (outputs - 1) & missing;
        }
    }
}

void CheckKernels(TGetKernel getKernel) {
    NPrivate::TMersenne64 random(82011);
    for (const ui32 dataParts : {4, 8}) {
        const TErasureType type(dataParts == 4 ? TErasureType::Erasure4Plus2Block : TErasureType::Erasure8Plus2Block);
        const ui32 count = dataParts + 2;
        const ui32 all = (1u << count) - 1;
        const ui32 parity = all ^ ((1u << dataParts) - 1);
        const size_t columnBytes = dataParts == 4 ? 32 : 80;
        for (const size_t blocks : {0, 1, 2, 3, 17}) {
            const size_t bytes = blocks * columnBytes;
            TDataPartSet encoded;
            type.SplitData(TErasureType::CrcModeNone, GenerateRandomString(random, bytes * dataParts), encoded);
            std::array<TString, 10> expected;
            for (ui32 i = 0; i < count; ++i) {
                expected[i] = encoded.Parts[i].OwnedString.ConvertToString();
            }
            for (size_t alignment = 0; alignment < 64; ++alignment) {
                std::array<std::unique_ptr<char[]>, 10> inputStorage;
                std::array<std::unique_ptr<char[]>, 10> outputStorage;
                for (ui32 i = 0; i < count; ++i) {
                    // No trailing padding: ASAN detects even a one-byte overread
                    // of the last column, for every alignment modulo 64.
                    inputStorage[i] = std::make_unique<char[]>(alignment + bytes);
                    memcpy(inputStorage[i].get() + alignment, expected[i].data(), bytes);
                    outputStorage[i] = std::make_unique<char[]>(alignment + bytes);
                }
                const auto check = [&](ui32 missing, ui32 outputs, bool split) {
                    const auto kernel = getKernel(dataParts, split ? 0 : missing, outputs);
                    if (!kernel) {
                        return; // Unsupported ISA or operation; production falls back to scalar.
                    }
                    NErasure::TInput input{};
                    NErasure::TOutput output{};
                    for (ui32 i = 0; i < count; ++i) {
                        if (!(missing >> i & 1)) {
                            input[i] = inputStorage[i].get() + alignment;
                        }
                        memset(outputStorage[i].get(), 0x5a, alignment + bytes);
                        if (outputs >> i & 1) {
                            output[i] = outputStorage[i].get() + alignment;
                        }
                    }
                    kernel(input, output, blocks);
                    for (ui32 i = 0; i < count; ++i) {
                        UNIT_ASSERT_VALUES_EQUAL(TString(inputStorage[i].get() + alignment, bytes), expected[i]);
                        UNIT_ASSERT_VALUES_EQUAL(TString(outputStorage[i].get(), alignment), TString(alignment, 0x5a));
                        const TString actual(outputStorage[i].get() + alignment, bytes);
                        UNIT_ASSERT_VALUES_EQUAL_C(actual, outputs >> i & 1 ? expected[i] : TString(bytes, 0x5a),
                            "dataParts=" << dataParts << " missing=" << missing << " outputs=" << outputs
                            << " blocks=" << blocks << " alignment=" << alignment);
                    }
                };
                for (ui32 outputs = parity; outputs; outputs = (outputs - 1) & parity) {
                    check(parity, outputs, true);
                }
                for (ui32 a = 0; a < count; ++a) {
                    for (ui32 b = 0; b <= a; ++b) {
                        const ui32 missing = (1u << a) | (1u << b);
                        for (ui32 outputs = missing; outputs; outputs = (outputs - 1) & missing) {
                            check(missing, outputs, false);
                        }
                    }
                }
            }
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(ErasureKernels) {
    Y_UNIT_TEST(ExplicitBackendSelectionAndFallback) {
        for (ui32 dataParts : {4, 8}) {
            const ui32 count = dataParts + 2;
            const auto check = [&](ui32 missing, ui32 outputs) {
                const auto scalar = NErasure::GetScalarKernel(dataParts, missing);
                UNIT_ASSERT(scalar);
                UNIT_ASSERT(NErasure::GetKernel(EErasureBackend::Scalar, dataParts, missing, outputs) == scalar);
                // GetSimdKernel never returns the scalar kernel: the caller decides
                // what to do when no SIMD kernel is available.
                UNIT_ASSERT(!NErasure::GetSimdKernel(EErasureBackend::Scalar, dataParts, missing, outputs));
                const auto avx2 = NErasure::GetAvx2Kernel(dataParts, missing, outputs);
#if defined(_x86_64_) && defined(__clang__)
                // Every supported loss/output mask must execute AVX2 when the
                // CPU supports it; a scalar fallback would hide missing kernels.
                UNIT_ASSERT_VALUES_EQUAL_C(bool(avx2), NX86::CachedHaveAVX2(),
                    "dataParts=" << dataParts << " missing=" << missing << " outputs=" << outputs);
#else
                UNIT_ASSERT(!avx2);
#endif
                UNIT_ASSERT(NErasure::GetSimdKernel(EErasureBackend::Avx2, dataParts, missing, outputs) == avx2);
                UNIT_ASSERT(NErasure::GetKernel(EErasureBackend::Avx2, dataParts, missing, outputs)
                    == (avx2 ? avx2 : scalar));
                UNIT_ASSERT(NErasure::GetKernel(static_cast<EErasureBackend>(255), dataParts, missing, outputs)
                    == scalar);
            };
            for (ui32 outputs : {0u, 1u << dataParts, 2u << dataParts, 3u << dataParts}) {
                check(0, outputs);
            }
            for (ui32 a = 0; a < count; ++a) {
                for (ui32 b = 0; b <= a; ++b) {
                    const ui32 missing = (1u << a) | (1u << b);
                    for (ui32 outputs = missing; outputs; outputs = (outputs - 1) & missing) {
                        check(missing, outputs);
                    }
                    check(missing, 0);
                }
            }
        }
        // Reject unsupported geometry and uncorrectable/out-of-range masks
        // before considering a specialized XOR or encoder shortcut.
        for (ui32 dataParts : {4, 8}) {
            UNIT_ASSERT(!NErasure::GetAvx2Kernel(dataParts, 7, 1));
            UNIT_ASSERT(!NErasure::GetAvx2Kernel(dataParts, 1u << (dataParts + 2), 3u << dataParts));
        }
        for (ui32 dataParts : {0, 3, 6, 32}) {
            UNIT_ASSERT(!NErasure::GetAvx2Kernel(dataParts, 0, 0));
        }
    }

    Y_UNIT_TEST(BackendResolution) {
        using E = EErasureBackend;
        const TErasureType b42(TErasureType::Erasure4Plus2Block);
        const TErasureType b82(TErasureType::Erasure8Plus2Block);
        const TErasureType b43(TErasureType::Erasure4Plus3Block);
        const TErasureType mirror(TErasureType::ErasureMirror3dc);
        constexpr auto None = TErasureType::CrcModeNone;
        constexpr auto Crc = TErasureType::CrcModeWholePart;
        UNIT_ASSERT(ResolveErasureBackend(None, b42, E::Default) == E::Block42Optimized);
        UNIT_ASSERT(ResolveErasureBackend(None, b82, E::Default) == E::Scalar);
        UNIT_ASSERT(ResolveErasureBackend(None, b43, E::Default) == E::Fallback);
        UNIT_ASSERT(ResolveErasureBackend(None, mirror, E::Default) == E::Fallback);
        // CRC and unsupported types are always served by the fallback.
        for (auto backend : Backends) {
            UNIT_ASSERT(ResolveErasureBackend(Crc, b42, backend) == E::Fallback);
            UNIT_ASSERT(ResolveErasureBackend(Crc, b82, backend) == E::Fallback);
            UNIT_ASSERT(ResolveErasureBackend(None, b43, backend) == E::Fallback);
            UNIT_ASSERT(ResolveErasureBackend(None, mirror, backend) == E::Fallback);
        }
        UNIT_ASSERT(ResolveErasureBackend(None, b42, E::Fallback) == E::Fallback);
        UNIT_ASSERT(ResolveErasureBackend(None, b82, E::Fallback) == E::Fallback);
        UNIT_ASSERT(ResolveErasureBackend(None, b42, E::Block42Optimized) == E::Block42Optimized);
        UNIT_ASSERT(ResolveErasureBackend(None, b82, E::Block42Optimized) == E::Fallback);
        for (auto backend : {E::Scalar, E::Avx2}) {
            UNIT_ASSERT(ResolveErasureBackend(None, b42, backend) == backend);
            UNIT_ASSERT(ResolveErasureBackend(None, b82, backend) == backend);
        }
    }

    Y_UNIT_TEST(ExplicitBackendsAllMasksTailsAndFragments) {
        for (auto backend : Backends) {
            for (auto species : {TErasureType::Erasure4Plus2Block, TErasureType::Erasure8Plus2Block}) {
                for (ui32 size : {0, 1, 31, 32, 79, 80, 127, 128, 129, 639, 640, 641, 4097}) {
                    CheckApi(backend, TErasureType(species), size, TErasureType::CrcModeNone);
                }
            }
        }
    }

    Y_UNIT_TEST(ExplicitBackendsContiguousInput) {
        // Sizes divisible by both block sizes (128 and 640) make every part one
        // whole chunk; 641 and 4097 mix in padded parts and tails.
        for (auto backend : Backends) {
            for (auto species : {TErasureType::Erasure4Plus2Block, TErasureType::Erasure8Plus2Block}) {
                for (ui32 size : {640, 1280, 4480, 641, 4097}) {
                    CheckApi(backend, TErasureType(species), size, TErasureType::CrcModeNone, false, true);
                }
            }
        }
    }

    Y_UNIT_TEST(ExplicitBackendsWithCrcFallback) {
        for (auto backend : Backends) {
            for (auto species : {TErasureType::Erasure4Plus2Block, TErasureType::Erasure8Plus2Block}) {
                for (ui32 size : {0, 641}) {
                    CheckApi(backend, TErasureType(species), size, TErasureType::CrcModeWholePart);
                }
            }
        }
    }

    Y_UNIT_TEST(CommonBlockLayoutWithFourDataParts) {
        // Exercise a second geometry directly. Production block-4-2 keeps
        // its original entry points, including their rope traversal.
        for (auto backend : Backends) {
            for (ui32 size : {0, 1, 31, 32, 127, 128, 129, 4097}) {
                CheckApi(backend, TErasureType::Erasure4Plus2Block, size, TErasureType::CrcModeNone, true);
            }
        }
    }

    Y_UNIT_TEST(OtherBlockCodesKeepScalarFallback) {
        NPrivate::TMersenne64 random(82011);
        for (auto species : {TErasureType::Erasure4Plus3Block, TErasureType::Erasure3Plus3Block}) {
            const TErasureType type(species);
            const ui32 count = type.TotalPartCount();
            const ui32 dataParts = type.DataParts();
            TVector<ui32> losses{0, 1, 3};
            if (species == TErasureType::Erasure4Plus3Block) {
                losses.push_back(7);
                losses.push_back(1u | (3u << dataParts));
                losses.push_back(7u << dataParts);
            }
            // The legacy 3+3 decoder does not handle every triple loss;
            // its exhaustive triple-loss test in erasure_ut.cpp is disabled.
            for (ui32 size : {0, 1, 641, 4097}) {
                const TString data = GenerateRandomString(random, size);
                TDataPartSet reference;
                type.SplitData(TErasureType::CrcModeNone, data, reference);
                for (auto backend : Backends) {
                    std::array<TRope, 10> storage;
                    std::span<TRope> encoded(storage.data(), count);
                    UNIT_ASSERT(ErasureSplit(TErasureType::CrcModeNone, type, Fragmented(data), encoded,
                        nullptr, GetDefaultRcBufAllocator(), backend));
                    for (ui32 part = 0; part < count; ++part) {
                        UNIT_ASSERT_VALUES_EQUAL(encoded[part].ConvertToString(),
                            reference.Parts[part].OwnedString.ConvertToString());
                    }
                    for (ui32 missing : losses) {
                        for (ui32 outputs : {0u, missing}) {
                            auto restoredParts = storage;
                            std::span<TRope> parts(restoredParts.data(), count);
                            for (ui32 part = 0; part < count; ++part) {
                                if (missing >> part & 1) {
                                    parts[part].clear();
                                }
                            }
                            TRope whole;
                            ErasureRestore(TErasureType::CrcModeNone, type, size, &whole, parts,
                                outputs, 0, false, backend);
                            UNIT_ASSERT_VALUES_EQUAL(whole.ConvertToString(), data);
                            for (ui32 part = 0; part < count; ++part) {
                                if ((outputs >> part & 1) || !(missing >> part & 1)) {
                                    UNIT_ASSERT_VALUES_EQUAL(parts[part].ConvertToString(),
                                        reference.Parts[part].OwnedString.ConvertToString());
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(ScalarAllMasksAndAlignments) {
        CheckKernels([](ui32 dataParts, ui32 missing, ui32) {
            return NErasure::GetScalarKernel(dataParts, missing);
        });
    }

    Y_UNIT_TEST(Avx2AllMasksAndAlignments) {
        CheckKernels(NErasure::GetAvx2Kernel);
    }
}

} // namespace NKikimr
