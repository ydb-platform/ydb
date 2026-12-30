#pragma once

#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/computation/mkql_block_impl.h>
#include <yql/essentials/minikql/runtime_settings/runtime_settings.h>

#include <util/random/random.h>
#include <util/generic/ptr.h>
#include <util/generic/scope.h>

#include <map>

// This file defines a fuzzing framework for MiniKQL blocks. It provides interfaces and implementations
// for controlled mutation of block data structures to test edge cases and ensure robustness.
// The framework supports various fuzzing strategies like removing optional bitmasks and shifting offsets.
namespace NKikimr::NMiniKQL {

struct TStreamFuzzOptions {
    bool InsertYields = true;
};

class IFuzzer {
public:
    virtual ~IFuzzer() = default;

    virtual arrow::Datum Fuzz(const arrow::ArrayData& input,
                              arrow::MemoryPool& memoryPool,
                              IRandomProvider& randomProvider) const = 0;
};

using TFuzzerList = TVector<THolder<IFuzzer>>;

class TFuzzerHolder {
public:
    static constexpr ui64 EmptyFuzzerId = 0;

    TFuzzerHolder();
    ~TFuzzerHolder();

    ui64 ReserveFuzzer();

    void CreateFuzzers(ui64 fuzzerIndex, const TType* type, const TTypeEnvironment& env,
                       NYql::EDatumValidationMode validationMode, bool chunked);

    [[nodiscard]] auto MakeScope() {
        return TDeferredOnceFunction([this, firstId = FuzzerIdx_]() noexcept {
            NodeToFuzzers_.erase(NodeToFuzzers_.lower_bound(firstId), NodeToFuzzers_.end());
        });
    }

    NYql::NUdf::TUnboxedValue ApplyFuzzers(NYql::NUdf::TUnboxedValue input,
                                           ui64 fuzzIdx,
                                           const THolderFactory& holderFactory,
                                           arrow::MemoryPool& memoryPool,
                                           IRandomProvider& randomProvider) const;

private:
    std::map<ui64, TFuzzerList> NodeToFuzzers_;
    ui64 FuzzerIdx_ = 1;
};

} // namespace NKikimr::NMiniKQL
