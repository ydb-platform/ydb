#include "dq_hash_combine.h"

#include <yql/essentials/minikql/mkql_safe_arithmetic_ops.h>
#include <yql/essentials/public/decimal/yql_decimal.h>
#include <yql/essentials/public/udf/udf_terminator.h>
#include <type_traits>
#include "dq_hash_combine_layout.h"
#include "dq_hash_operator_common.h"
#include "dq_hash_operator_serdes.h"
#include "dq_rh_hash.h"
#include "type_utils.h"
#include "coro_tasks.h"

#include <yql/essentials/public/udf/arrow/block_builder.h>
#include <yql/essentials/public/udf/arrow/util.h>
#include <yql/essentials/minikql/comp_nodes/mkql_rh_hash.h>
#include <yql/essentials/minikql/comp_nodes/mkql_counters.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_spiller_adapter.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_codegen.h>  // Y_IGNORE
#include <yql/essentials/minikql/computation/mkql_llvm_base.h>  // Y_IGNORE
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_utils.h>
#include <yql/essentials/minikql/defs.h>

#include <util/generic/scope.h>
#include <util/system/backtrace.h>

#include <yql/essentials/utils/yql_panic.h>

#include <algorithm>
#include <array>
#include <limits>
#include <cmath>

namespace NKikimr {
namespace NMiniKQL {

using NUdf::TUnboxedValue;
using NUdf::TUnboxedValuePod;

namespace {

bool HasMemoryForProcessing() {
    return !TlsAllocState->IsMemoryYellowZoneEnabled();
}

bool SpillingTime() {
    return !HasMemoryForProcessing() || TlsAllocState->GetMaximumLimitValueReached();
}

// Keeping the function around for debugging
[[maybe_unused]] void DebugPrintUV(TUnboxedValuePod& uv) {
    Cerr << "----- UV at " << (size_t)(&uv) << Endl;
    Cerr << "Refcount: " << uv.RefCount() << Endl;
    Cerr << "IsString: " << uv.IsString() << "; IsEmbedded: " << uv.IsEmbedded() << Endl;
    if (uv.IsString()) {
        Cerr << "Raw string ptr: " << (size_t)uv.AsRawStringValue()->Data() << Endl;
    }
    uv.Dump(Cerr);
    Cerr << Endl;
}

size_t CalcMaxBlockLenForOutput(std::vector<TType*> wideComponents) {
    size_t maxBlockItemSize = 0;
    for (ui32 i = 0; i < wideComponents.size() - 1; ++i) {
        maxBlockItemSize = std::max(maxBlockItemSize, CalcMaxBlockItemSize(wideComponents[i]));
    }

    return CalcBlockLen(maxBlockItemSize);
}

static ui64 GetInstanceSeed(void* self) {
    char buf[sizeof(void*)];
    WriteUnaligned<void*>(buf, self);
    return CityHash64(buf, sizeof(buf));
}

static Y_FORCE_INLINE ui32 GlobalHashToRhItemHash(ui64 hash) {
    return static_cast<ui32>(hash >> 32);
}

struct TSegmentedArena
{
    // TODO: Build a proper class
    const size_t PageSize;

    struct TPageEntry {
        TPageEntry* Prev;
        void* Page;
        ui32 Tag;
        ui32 Used;
    };

    TPagedArena Storage;

    using TPageList = std::deque<TPageEntry>;
    TPageList Pages;
    std::vector<TPageEntry*> PagesByTag;

    size_t AllocSize = 0;
    size_t UsedMem = 0;
    ui32 PageCapacity = 0;
    TPageList::iterator LastUsedPage;
    bool NeedNewPages = true;

    struct TIterator {
        bool Valid = false;
        TPageList::iterator Page;
        TPageList::iterator PageEnd;
        ui32 Index;
        size_t AllocSize;

        const void* PeekInPage(ui32 offset) const {
            if (!Valid || offset >= Page->Used - Index) {
                return nullptr;
            }
            return static_cast<const char*>(Page->Page) + AllocSize * (Index + offset);
        }

        void* Next() {
            if (!Valid) {
                [[unlikely]] return nullptr;
            }
            while (Page != PageEnd) {
                if (Index >= Page->Used) {
                    ++Page;
                    Index = 0;
                    continue;
                }
                return static_cast<char*>(Page->Page) + (AllocSize * Index++);
            }
            Valid = false;
            return nullptr;
        }
    };

    explicit TSegmentedArena(size_t pageSize)
        : PageSize(pageSize)
        , Storage(TlsAllocState)
        , LastUsedPage(Pages.end())
    {
    }

    TPageEntry* GetPageForAlloc(const ui32 tag) {
        MKQL_ENSURE(AllocSize > 0, "Allocation size must be specified via Format(...)");

        auto& prevPtr = PagesByTag.at(tag);

        TPageEntry* pagePtr = nullptr;
        if (prevPtr == nullptr || prevPtr->Used >= PageCapacity) {
            if (LastUsedPage == Pages.end()) {
                auto rawPtr = Storage.Alloc(PageSize, EMemorySubPool::Temporary);
                pagePtr = &Pages.emplace_back(TPageEntry{
                    .Prev = prevPtr,
                    .Page = rawPtr,
                    .Tag = tag,
                    .Used = 0,
                });
                LastUsedPage = Pages.end();
            } else {
                pagePtr = &*LastUsedPage;
                ++LastUsedPage;
                pagePtr->Prev = prevPtr;
                pagePtr->Tag = tag;
                pagePtr->Used = 0;
            }
            PagesByTag[tag] = pagePtr;
        } else {
            pagePtr = prevPtr;
        }
        return pagePtr;
    }

    template <typename T = char, typename TInit>
    T* Alloc(const ui32 tag, TInit&& init) {
        auto* page = GetPageForAlloc(tag);
        auto* record = reinterpret_cast<T*>(static_cast<char*>(page->Page) + AllocSize * page->Used);
        init(record);
        ++page->Used;
        UsedMem += AllocSize;
        NeedNewPages = LastUsedPage == Pages.end() && page->Used == PageCapacity;
        return record;
    }

    // Iterate all entries ignoring tags
    TIterator Iterator() {
        return TIterator {
            .Valid = (Pages.begin() != LastUsedPage) && (Pages.begin()->Used > 0),
            .Page = Pages.begin(),
            .PageEnd = LastUsedPage,
            .Index = 0u,
            .AllocSize = AllocSize
        };
    }

    void Format(const ui32 numTags, const size_t allocSize) {
        MKQL_ENSURE(allocSize && allocSize <= PageSize,
            "Invalid aggregation record size " << allocSize << " for page of size " << PageSize);
        AllocSize = allocSize;
        PageCapacity = std::min<size_t>(PageSize / AllocSize, std::numeric_limits<ui32>::max());
        PagesByTag.clear();
        PagesByTag.resize(numTags, nullptr);
        LastUsedPage = Pages.begin();
        NeedNewPages = Pages.empty();
        UsedMem = 0;
    }

    void Clear() {
        AllocSize = 0;
        Pages.clear();
        LastUsedPage = Pages.end();
        PagesByTag.clear();
        Storage.Clear();
    }

    size_t GetUsedMem()
    {
        return UsedMem;
    }
};

template <typename TGetValue>
void FillWithRefs(TUnboxedValuePod* values, size_t count, TGetValue&& getValue) {
    size_t filled = 0;
    try {
        for (; filled < count; ++filled) {
            const auto value = getValue(filled);
            value.Ref();
            values[filled] = value;
        }
    } catch (...) {
        for (size_t i = 0; i < filled; ++i) {
            values[i].UnRef();
        }
        throw;
    }
}

std::optional<size_t> EstimateUvPackSize(const TArrayRef<const TUnboxedValuePod> items, const TArrayRef<TType* const> types) {
    size_t sizeSum = 0;
    for (size_t i = 0; i < items.size(); ++i) {
        const auto size = TDqHashCombineTupleLayout::EstimateValueMemorySize(items[i], types[i], true);
        if (!size) {
            return {};
        }
        sizeSum += *size;
    }

    return sizeSum;
}

} // anonymous namespace

class IAggregation
{
public:
    virtual void InitState(void* rawState, TUnboxedValue* const* row) = 0;
    virtual void UpdateState(void* rawState, TUnboxedValue* const* row) = 0;
    virtual void ExtractState(void* rawState, TUnboxedValue* const* output) = 0;

    virtual ~IAggregation() {
    }
};

// Wrapper for a WideCombiner-style lambda-based aggregation
class TGenericAggregation: public IAggregation
{
protected:
    TComputationContext& Ctx;
    const NDqHashOperatorCommon::TCombinerNodes& Nodes;
    const TDqHashCombineTupleLayout& Layout;
    const void* IncompleteState = nullptr;

public:
    TGenericAggregation(
        TComputationContext& ctx,
        const NDqHashOperatorCommon::TCombinerNodes& nodes,
        const TDqHashCombineTupleLayout& layout
    )
        : Ctx(ctx)
        , Nodes(nodes)
        , Layout(layout)
    {
    }

    bool CanSnapshot(const void* state) const noexcept {
        return state != IncompleteState;
    }

    // Assumes the key part of the Finish lambda input has been initialized
    void ExtractState(void* rawState, TUnboxedValue* const* output) override {
        Layout.UnpackMoveTo(rawState, [&](size_t index, TUnboxedValue&& value) {
            Nodes.FinishStateNodes[index]->SetValue(Ctx, std::move(value));
        });

        TUnboxedValue* const* outputIter = output;

        for (const auto& node : Nodes.FinishResultNodes) {
            if (const auto out = *outputIter++) {
                *out = node->GetValue(Ctx);
            }
        }
    }
};

struct TRequiredStateValidity {
    static constexpr bool HasOptional = false;

    bool IsPresent() const { return true; }
    void Next() {}
};

struct TSequentialStateValidity {
    static constexpr bool HasOptional = true;
    ui32& Word;
    ui32 Mask = 1;

    bool IsPresent() const { return Word & Mask; }
    void SetPresent(bool present) {
        Word = present ? Word | Mask : Word & ~Mask;
    }
    void Next() { Mask <<= 1; }
};

struct TStateValidityBit {
    ui32 WordIndex;
    ui32 Mask;
};

template <bool Mixed>
struct TIndexedStateValidity {
    static constexpr bool HasOptional = true;
    ui32* Words;
    const TStateValidityBit* Bit;

    bool IsPresent() const {
        if constexpr (Mixed) {
            if (!Bit->Mask) {
                return true;
            }
        }
        return Words[Bit->WordIndex] & Bit->Mask;
    }
    void SetPresent(bool present) {
        if constexpr (Mixed) {
            if (!Bit->Mask) {
                MKQL_ENSURE(present, "Empty value for required native aggregation state");
                return;
            }
        }
        auto& word = Words[Bit->WordIndex];
        word = present ? word | Bit->Mask : word & ~Bit->Mask;
    }
    void Next() { ++Bit; }
};

Y_FORCE_INLINE void LoadUnboxedState(TComputationContext& ctx, void* rawState, const TComputationExternalNodePtrVector& nodes) {
    auto* state = static_cast<TUnboxedValuePod*>(rawState);
    for (auto* node : nodes) {
        auto& destination = node->RefValue(ctx);
        state->Ref();
        destination.UnRef();
        static_cast<TUnboxedValuePod&>(destination) = *state++;
    }
}

template <bool Replace>
Y_FORCE_INLINE void PackUnboxedState(TComputationContext& ctx, void* rawState, const TComputationNodePtrVector& nodes) {
    auto* state = static_cast<TUnboxedValuePod*>(rawState);
    for (auto* node : nodes) {
        auto value = node->GetValue(ctx);
        if constexpr (Replace) {
            state->UnRef();
        }
        *state++ = value;
        static_cast<TUnboxedValuePod&>(value) = TUnboxedValuePod{};
    }
}

template <typename T, typename TValidity>
Y_FORCE_INLINE void LoadNativeState(TComputationContext& ctx, const void* rawState,
    const TComputationExternalNodePtrVector& nodes, TValidity validity)
{
    const auto* state = static_cast<const char*>(rawState);
    for (auto* node : nodes) {
        auto& destination = node->RefValue(ctx);
        TUnboxedValuePod value(ui64{0});
        std::memcpy(value.GetRawPtr(), state, sizeof(T));
        if (!validity.IsPresent()) {
            value = TUnboxedValuePod{};
        }
        validity.Next();
        destination.UnRef();
        static_cast<TUnboxedValuePod&>(destination) = value;
        state += sizeof(T);
    }
}

template <typename T, typename TValidity>
Y_FORCE_INLINE void PackNativeState(TComputationContext& ctx, void* rawState,
    const TComputationNodePtrVector& nodes, TValidity validity)
{
    auto* state = static_cast<char*>(rawState);
    for (auto* node : nodes) {
        auto value = node->GetValue(ctx);
        if constexpr (TValidity::HasOptional) {
            if (value.HasValue()) {
                std::memcpy(state, value.GetRawPtr(), sizeof(T));
            } else {
                WriteUnaligned<T>(state, 0);
            }
            validity.SetPresent(value.HasValue());
        } else {
            MKQL_ENSURE(value.HasValue(), "Empty value for required native aggregation state");
            std::memcpy(state, value.GetRawPtr(), sizeof(T));
        }
        static_cast<TUnboxedValuePod&>(value) = TUnboxedValuePod{};
        validity.Next();
        state += sizeof(T);
    }
}

class TUnboxedGenericAggregation final: public TGenericAggregation {
public:
    using TGenericAggregation::TGenericAggregation;

    void UpdateState(void* rawState, TUnboxedValue* const*) override {
        LoadUnboxedState(Ctx, rawState, Nodes.StateNodes);
        PackUnboxedState<true>(Ctx, rawState, Nodes.UpdateResultNodes);
    }

    void InitState(void* rawState, TUnboxedValue* const*) override {
        PackUnboxedState<false>(Ctx, rawState, Nodes.InitResultNodes);
    }
};

template <typename T, bool Optional>
class TNativeGenericAggregation final: public TGenericAggregation {
public:
    TNativeGenericAggregation(TComputationContext& ctx, const NDqHashOperatorCommon::TCombinerNodes& nodes,
        const TDqHashCombineTupleLayout& layout)
        : TGenericAggregation(ctx, nodes, layout)
        , PayloadOffset(layout.GetItems().front().Offset)
        , ValidityOffset(layout.GetValidityOffset())
    {}

    void UpdateState(void* rawState, TUnboxedValue* const*) override {
        const auto* state = static_cast<const char*>(rawState);
        if constexpr (Optional) {
            ui32 validity = ReadUnaligned<ui32>(state + ValidityOffset);
            LoadNativeState<T>(Ctx, state + PayloadOffset, Nodes.StateNodes, TSequentialStateValidity{validity});
        } else {
            LoadNativeState<T>(Ctx, state + PayloadOffset, Nodes.StateNodes, TRequiredStateValidity{});
        }
        Pack(rawState, Nodes.UpdateResultNodes);
    }

    void InitState(void* rawState, TUnboxedValue* const*) override {
        Pack(rawState, Nodes.InitResultNodes);
    }

private:
    void Pack(void* rawState, const TComputationNodePtrVector& nodes) {
        auto* state = static_cast<char*>(rawState);
        if constexpr (Optional) {
            auto* word = state + ValidityOffset;
            ui32 validity = ReadUnaligned<ui32>(word);
            // Commit completed fields even if a later result throws
            Y_DEFER { WriteUnaligned<ui32>(word, validity); };
            PackNativeState<T>(Ctx, state + PayloadOffset, nodes, TSequentialStateValidity{validity});
        } else {
            PackNativeState<T>(Ctx, state + PayloadOffset, nodes, TRequiredStateValidity{});
        }
    }

    const size_t PayloadOffset;
    const size_t ValidityOffset;
};

class TMixedGenericAggregation final: public TGenericAggregation {
    enum class EOptionality { Required, Optional, Mixed };

    struct TSection {
        size_t Offset = 0;
        TComputationExternalNodePtrVector StateNodes;
        TComputationNodePtrVector InitNodes;
        TComputationNodePtrVector UpdateNodes;
        std::vector<TStateValidityBit> ValidityBits;
        EOptionality Optionality = EOptionality::Required;
    };

public:
    TMixedGenericAggregation(TComputationContext& ctx, const NDqHashOperatorCommon::TCombinerNodes& nodes,
        const TDqHashCombineTupleLayout& layout)
        : TGenericAggregation(ctx, nodes, layout)
        , ValidityWords(layout.GetValidityWordCount())
        , ValidityOffset(layout.GetValidityOffset())
    {
        for (const auto& item : layout.GetItems()) {
            auto& section = item.Storage == TDqHashCombineTupleLayout::EStorage::Unboxed ? Unboxed :
                item.Storage == TDqHashCombineTupleLayout::EStorage::Native64 ? Native64 :
                item.Storage == TDqHashCombineTupleLayout::EStorage::Native32 ? Native32 : Native16;
            if (section.StateNodes.empty()) {
                section.Offset = item.Offset;
            }
            section.StateNodes.push_back(nodes.StateNodes[item.LogicalIndex]);
            section.InitNodes.push_back(nodes.InitResultNodes[item.LogicalIndex]);
            section.UpdateNodes.push_back(nodes.UpdateResultNodes[item.LogicalIndex]);
            if (item.Storage != TDqHashCombineTupleLayout::EStorage::Unboxed) {
                section.ValidityBits.push_back({
                    item.ValidityMask ? ui32((item.ValidityOffset - ValidityOffset) / sizeof(ui32)) : 0,
                    item.ValidityMask});
            }
        }
        for (auto* section : {&Native64, &Native32, &Native16}) {
            const size_t optional = std::count_if(section->ValidityBits.begin(), section->ValidityBits.end(),
                [](const auto& bit) { return bit.Mask != 0; });
            section->Optionality = !optional ? EOptionality::Required :
                optional == section->ValidityBits.size() ? EOptionality::Optional : EOptionality::Mixed;
        }
    }

    void UpdateState(void* rawState, TUnboxedValue* const*) override {
        ReadValidity(rawState);
        auto* state = static_cast<char*>(rawState);
        LoadUnboxedState(Ctx, state + Unboxed.Offset, Unboxed.StateNodes);
        LoadNative<ui64>(state, Native64);
        LoadNative<ui32>(state, Native32);
        LoadNative<ui16>(state, Native16);
        // All external state arguments must be loaded before any result is evaluated
        Pack<true>(state);
    }

    void InitState(void* rawState, TUnboxedValue* const*) override {
        ReadValidity(rawState);
        Pack<false>(static_cast<char*>(rawState));
    }

private:
    void ReadValidity(const void* rawState) {
        if (ValidityWords.size() == 1) {
            ValidityWords.front() = ReadUnaligned<ui32>(static_cast<const char*>(rawState) + ValidityOffset);
        } else if (!ValidityWords.empty()) {
            std::memcpy(ValidityWords.data(), static_cast<const char*>(rawState) + ValidityOffset,
                ValidityWords.size() * sizeof(ui32));
        }
    }

    template <typename T>
    Y_FORCE_INLINE void LoadNative(const char* state, const TSection& section) {
        if (section.StateNodes.empty()) {
            return;
        }
        state += section.Offset;
        switch (section.Optionality) {
            case EOptionality::Required:
                LoadNativeState<T>(Ctx, state, section.StateNodes, TRequiredStateValidity{});
                break;
            case EOptionality::Optional:
                LoadNativeState<T>(Ctx, state, section.StateNodes,
                    TIndexedStateValidity<false>{ValidityWords.data(), section.ValidityBits.data()});
                break;
            case EOptionality::Mixed:
                LoadNativeState<T>(Ctx, state, section.StateNodes,
                    TIndexedStateValidity<true>{ValidityWords.data(), section.ValidityBits.data()});
                break;
        }
    }

    template <typename T, bool Replace>
    Y_FORCE_INLINE void PackNative(char* state, const TSection& section) {
        const auto& nodes = Replace ? section.UpdateNodes : section.InitNodes;
        if (nodes.empty()) {
            return;
        }
        state += section.Offset;
        switch (section.Optionality) {
            case EOptionality::Required:
                PackNativeState<T>(Ctx, state, nodes, TRequiredStateValidity{});
                break;
            case EOptionality::Optional:
                PackNativeState<T>(Ctx, state, nodes,
                    TIndexedStateValidity<false>{ValidityWords.data(), section.ValidityBits.data()});
                break;
            case EOptionality::Mixed:
                PackNativeState<T>(Ctx, state, nodes,
                    TIndexedStateValidity<true>{ValidityWords.data(), section.ValidityBits.data()});
                break;
        }
    }

    template <bool Replace>
    void Pack(char* state) {
        // Width sections can share validity words; commit completed fields on exceptions too
        Y_DEFER {
            if (ValidityWords.size() == 1) {
                WriteUnaligned<ui32>(state + ValidityOffset, ValidityWords.front());
            } else if (!ValidityWords.empty()) {
                std::memcpy(state + ValidityOffset, ValidityWords.data(), ValidityWords.size() * sizeof(ui32));
            }
        };
        PackUnboxedState<Replace>(Ctx, state + Unboxed.Offset, Replace ? Unboxed.UpdateNodes : Unboxed.InitNodes);
        PackNative<ui64, Replace>(state, Native64);
        PackNative<ui32, Replace>(state, Native32);
        PackNative<ui16, Replace>(state, Native16);
    }

    TSection Unboxed;
    TSection Native64;
    TSection Native32;
    TSection Native16;
    std::vector<ui32> ValidityWords;
    const size_t ValidityOffset;
};

struct TNativeBinding {
    ui32 Offset;
    ui32 ValidityOffset;
    ui32 ValidityMask;
    ui32 Input;
    bool Unboxed = false;
    bool InputFirst = false;
    ui8 ResultPrecision = 0;
};

using TNativeRowKernel = void (*)(const TNativeBinding&, char*, TUnboxedValue* const*);
using TNativeFinishKernel = TUnboxedValue (*)(const TNativeBinding&, const char*, const TString&, TComputationContext&);

Y_FORCE_INLINE bool NativePresent(const TNativeBinding& binding, const char* state) {
    if (binding.Unboxed) {
        return ReadUnaligned<TUnboxedValuePod>(state + binding.Offset).HasValue();
    }
    return ReadUnaligned<ui32>(state + binding.ValidityOffset) & binding.ValidityMask;
}

Y_FORCE_INLINE void NativeSetPresent(const TNativeBinding& binding, char* state) {
    if (binding.Unboxed) {
        return;
    }
    auto* word = state + binding.ValidityOffset;
    WriteUnaligned<ui32>(word, ReadUnaligned<ui32>(word) | binding.ValidityMask);
}

template <typename T>
T NativeLoad(const TNativeBinding& binding, const char* state) {
    if (binding.Unboxed) {
        return ReadUnaligned<TUnboxedValuePod>(state + binding.Offset).Get<T>();
    }
    return ReadUnaligned<T>(state + binding.Offset);
}

template <typename T>
void NativeStore(const TNativeBinding& binding, char* state, T value) {
    if (binding.Unboxed) {
        WriteUnaligned<TUnboxedValuePod>(state + binding.Offset, TUnboxedValuePod(value));
    } else {
        WriteUnaligned<T>(state + binding.Offset, value);
    }
}

template <typename T, NDqHashOperatorCommon::ENativeAggregation Operation, bool Optional, bool Init>
void NativeSelect(const TNativeBinding& binding, char* state, TUnboxedValue* const* input) {
    using NDqHashOperatorCommon::ENativeAggregation;
    const auto& value = *input[binding.Input];
    if constexpr (Optional) {
        if (!value) {
            return;
        }
    }
    T result = value.Get<T>();
    if constexpr (!Init) {
        if (!Optional || NativePresent(binding, state)) {
            const T current = NativeLoad<T>(binding, state);
            if constexpr (Operation == ENativeAggregation::Some) {
                return;
            } else {
                const T left = binding.InputFirst ? result : current;
                const T right = binding.InputFirst ? current : result;
                if constexpr (Operation == ENativeAggregation::Min) {
                    if constexpr (std::is_floating_point_v<T>) {
                        result = left < right || std::isnan(right) ? left : right;
                    } else {
                        result = std::min(left, right);
                    }
                } else {
                    if constexpr (std::is_floating_point_v<T>) {
                        result = left > right || std::isnan(left) ? left : right;
                    } else {
                        result = std::max(left, right);
                    }
                }
            }
        }
    }
    NativeStore<T>(binding, state, result);
    if constexpr (Optional) {
        NativeSetPresent(binding, state);
    }
}

template <typename T>
using TAvgSum = std::conditional_t<std::is_same_v<T, NYql::NDecimal::TInt128>, TUnboxedValuePod, double>;

template <typename TSum, typename TInput>
TSum NativeSumOperand(const TUnboxedValuePod& value) {
    if constexpr (std::is_same_v<TSum, TUnboxedValuePod>) {
        return value;
    } else {
        return static_cast<TSum>(value.Get<TInput>());
    }
}

template <typename T>
T AddNativeSum(T lhs, T rhs) {
    if constexpr (std::is_same_v<T, TUnboxedValuePod>) {
        return TUnboxedValuePod(NYql::NDecimal::Add(lhs.GetInt128(), rhs.GetInt128(), NYql::NDecimal::MaxPrecision));
    } else if constexpr (std::is_same_v<T, double>) {
        return lhs + rhs;
    } else {
        return SafeAdd(lhs, rhs);
    }
}

template <typename T, bool Merge, bool Optional, bool Init>
void NativeAvg(const TNativeBinding& binding, char* state, TUnboxedValue* const* input) {
    const auto& value = *input[binding.Input];
    if constexpr (Optional) {
        if (!value) {
            return;
        }
    }
    using TSum = TAvgSum<T>;
    TSum sum;
    ui64 count;
    if constexpr (Merge) {
        sum = NativeSumOperand<TSum, TSum>(value.GetElement(0));
        count = value.GetElement(1).Get<ui64>();
    } else {
        sum = NativeSumOperand<TSum, T>(value);
        count = 1;
    }
    auto* payload = state + binding.Offset;
    if constexpr (!Init) {
        if (!Optional || NativePresent(binding, state)) {
            sum = AddNativeSum(ReadUnaligned<TSum>(payload), sum);
            count += ReadUnaligned<ui64>(payload + sizeof(TSum));
        }
    }
    WriteUnaligned<TSum>(payload, sum);
    WriteUnaligned<ui64>(payload + sizeof(TSum), count);
    if constexpr (Optional) {
        NativeSetPresent(binding, state);
    }
}

template <typename T, bool Optional, bool Init>
void NativeSum(const TNativeBinding& binding, char* state, TUnboxedValue* const* input) {
    const auto& value = *input[binding.Input];
    if constexpr (Optional) {
        if (!value) {
            return;
        }
    }
    using TAccumulator = std::conditional_t<std::is_same_v<T, NYql::NDecimal::TInt128>, TUnboxedValuePod,
        std::conditional_t<std::is_signed_v<T>, i64, ui64>>;
    auto operand = NativeSumOperand<TAccumulator, T>(value);
    auto* payload = state + binding.Offset;
    if constexpr (!Init) {
        if (!Optional || NativePresent(binding, state)) {
            operand = AddNativeSum(ReadUnaligned<TAccumulator>(payload), operand);
        }
    }
    WriteUnaligned<TAccumulator>(payload, operand);
    if constexpr (Optional) {
        NativeSetPresent(binding, state);
    }
}

template <bool Present, bool Init>
void NativeCount(const TNativeBinding& binding, char* state, TUnboxedValue* const* input) {
    ui64 increment = 1;
    if constexpr (Present) {
        increment = input[binding.Input]->HasValue();
    }
    auto* payload = state + binding.Offset;
    if constexpr (Init) {
        WriteUnaligned<ui64>(payload, increment);
    } else {
        WriteUnaligned<ui64>(payload, ReadUnaligned<ui64>(payload) + increment);
    }
}

template <typename T, bool Optional, bool Unwrap>
TUnboxedValue NativeFinish(const TNativeBinding& binding, const char* state, const TString& error, TComputationContext&) {
    if constexpr (Optional) {
        if (!NativePresent(binding, state)) {
            if constexpr (Unwrap) {
                UdfTerminate(error.c_str());
            }
            return {};
        }
    }
    return TUnboxedValuePod(NativeLoad<T>(binding, state));
}

template <typename TSum, bool Partial, bool Optional, bool Unwrap>
TUnboxedValue NativeAvgFinish(const TNativeBinding& binding, const char* state, const TString& error, TComputationContext& ctx) {
    if constexpr (Optional) {
        if (!NativePresent(binding, state)) {
            if constexpr (Unwrap) {
                UdfTerminate(error.c_str());
            }
            return {};
        }
    }
    const auto sum = ReadUnaligned<TSum>(state + binding.Offset);
    const ui64 count = ReadUnaligned<ui64>(state + binding.Offset + sizeof(TSum));
    if constexpr (Partial) {
        TUnboxedValue* values = nullptr;
        TUnboxedValue result = ctx.HolderFactory.CreateDirectArrayHolder(2, values);
        values[0] = TUnboxedValuePod(sum);
        values[1] = TUnboxedValuePod(count);
        return result;
    } else if constexpr (std::is_same_v<TSum, TUnboxedValuePod>) {
        using namespace NYql::NDecimal;
        const auto average = Div(sum.GetInt128(), count);
        if (IsNormal(average, binding.ResultPrecision) || IsNan(average)) {
            return TUnboxedValuePod(average);
        }
        return TUnboxedValuePod(average > 0 ? Inf() : -Inf());
    } else {
        return TUnboxedValuePod(sum / static_cast<double>(count));
    }
}

class TNativeAggregation final : public TGenericAggregation {
    struct TEntry {
        TNativeBinding Binding;
        TNativeRowKernel Init;
        TNativeRowKernel Update;
    };
    struct TFinish {
        TNativeBinding Binding;
        TNativeFinishKernel Kernel = nullptr;
        TString Error;
        std::optional<ui32> Key = std::nullopt;
    };
    std::vector<TEntry> Entries;
    std::vector<TDqHashCombineTupleLayout::TItem> Residual;
    std::vector<TDqHashCombineTupleLayout::TItem> ResidualFinish;
    std::vector<TFinish> Outputs;

    template <typename T>
    static void BindSum(TEntry& entry, bool optional) {
        entry.Init = optional ? NativeSum<T, true, true> : NativeSum<T, false, true>;
        entry.Update = optional ? NativeSum<T, true, false> : NativeSum<T, false, false>;
    }

    template <typename T>
    static void BindFinish(TFinish& finish, const NDqHashOperatorCommon::TNativeAggregationPlan& plan) {
        const bool unwrap = plan.Finalizer == NDqHashOperatorCommon::ENativeFinalizer::Unwrap;
        finish.Kernel = !plan.Optional ? NativeFinish<T, false, false> :
            unwrap ? NativeFinish<T, true, true> : NativeFinish<T, true, false>;
    }

    template <typename T, NDqHashOperatorCommon::ENativeAggregation Operation>
    static void BindSelect(TEntry& entry, bool optional) {
        entry.Init = optional ? NativeSelect<T, Operation, true, true> : NativeSelect<T, Operation, false, true>;
        entry.Update = optional ? NativeSelect<T, Operation, true, false> : NativeSelect<T, Operation, false, false>;
    }

    template <typename T, bool Merge>
    static void BindAvg(TEntry& entry, bool optional) {
        entry.Init = optional ? NativeAvg<T, Merge, true, true> : NativeAvg<T, Merge, false, true>;
        entry.Update = optional ? NativeAvg<T, Merge, true, false> : NativeAvg<T, Merge, false, false>;
    }

    template <typename TSum, bool Partial>
    static void BindAvgFinish(TFinish& finish, const NDqHashOperatorCommon::TNativeAggregationPlan& plan) {
        using NDqHashOperatorCommon::ENativeFinalizer;
        const bool unwrap = plan.Finalizer == ENativeFinalizer::Unwrap || plan.Finalizer == ENativeFinalizer::AvgUnwrap;
        finish.Kernel = !plan.Optional ? NativeAvgFinish<TSum, Partial, false, false> :
            unwrap ? NativeAvgFinish<TSum, Partial, true, true> : NativeAvgFinish<TSum, Partial, true, false>;
    }

    template <typename T>
    static void Bind(TEntry& entry, TFinish& finish, const NDqHashOperatorCommon::TNativeAggregationPlan& plan) {
        using namespace NDqHashOperatorCommon;
        switch (plan.Aggregation) {
            case ENativeAggregation::Sum:
                if constexpr (std::is_same_v<T, NYql::NDecimal::TInt128>) {
                    BindSum<T>(entry, plan.Optional);
                    BindFinish<T>(finish, plan);
                } else if constexpr (std::is_integral_v<T>) {
                    BindSum<T>(entry, plan.Optional);
                    BindFinish<ui64>(finish, plan);
                } else {
                    MKQL_ENSURE(false, "Native sum requires an integer or Decimal");
                }
                break;
            case ENativeAggregation::CountRows:
                entry.Init = NativeCount<false, true>;
                entry.Update = NativeCount<false, false>;
                BindFinish<ui64>(finish, plan);
                break;
            case ENativeAggregation::CountPresent:
                entry.Init = NativeCount<true, true>;
                entry.Update = NativeCount<true, false>;
                BindFinish<ui64>(finish, plan);
                break;
            case ENativeAggregation::Min:
                BindSelect<T, ENativeAggregation::Min>(entry, plan.Optional);
                BindFinish<T>(finish, plan);
                break;
            case ENativeAggregation::Max:
                BindSelect<T, ENativeAggregation::Max>(entry, plan.Optional);
                BindFinish<T>(finish, plan);
                break;
            case ENativeAggregation::Some:
                BindSelect<T, ENativeAggregation::Some>(entry, plan.Optional);
                BindFinish<T>(finish, plan);
                break;
            case ENativeAggregation::Avg:
            case ENativeAggregation::AvgMerge:
                if (plan.Aggregation == ENativeAggregation::Avg) {
                    BindAvg<T, false>(entry, plan.Optional);
                } else {
                    BindAvg<T, true>(entry, plan.Optional);
                }
                if (plan.Finalizer == ENativeFinalizer::Identity || plan.Finalizer == ENativeFinalizer::Just ||
                    plan.Finalizer == ENativeFinalizer::Unwrap) {
                    BindAvgFinish<TAvgSum<T>, true>(finish, plan);
                } else {
                    BindAvgFinish<TAvgSum<T>, false>(finish, plan);
                }
                break;
        }
    }

public:
    TNativeAggregation(TComputationContext& ctx, const NDqHashOperatorCommon::TCombinerNodes& nodes,
        const TDqHashCombineTupleLayout& layout)
        : TGenericAggregation(ctx, nodes, layout)
        , Outputs(nodes.FinishResultNodes.size())
    {
        using namespace NDqHashOperatorCommon;
        std::vector<bool> owned(nodes.StateNodes.size());
        for (const auto& plan : nodes.NativeAggregations) {
            const auto& item = layout.GetLogicalItem(plan.State);
            MKQL_ENSURE(IsNativeAvg(plan.Aggregation) == (item.Storage == TDqHashCombineTupleLayout::EStorage::Avg),
                "Native state layout mismatch");
            TEntry entry{{item.Offset, item.ValidityOffset, item.ValidityMask, plan.Input,
                item.Storage == TDqHashCombineTupleLayout::EStorage::Unboxed, plan.InputFirst, plan.ResultPrecision}, nullptr, nullptr};
            TFinish finish{entry.Binding, nullptr, plan.UnwrapError};
            switch (plan.InputSlot) {
#define BIND_NATIVE(slot, type) case NUdf::EDataSlot::slot: Bind<type>(entry, finish, plan); break
                BIND_NATIVE(Int8, i8); BIND_NATIVE(Int16, i16); BIND_NATIVE(Int32, i32); BIND_NATIVE(Int64, i64);
                BIND_NATIVE(Uint8, ui8); BIND_NATIVE(Uint16, ui16); BIND_NATIVE(Uint32, ui32); BIND_NATIVE(Uint64, ui64);
                BIND_NATIVE(Float, float); BIND_NATIVE(Double, double);
                BIND_NATIVE(Decimal, NYql::NDecimal::TInt128);
#undef BIND_NATIVE
                default: MKQL_ENSURE(false, "Unsupported native aggregation type");
            }
            Entries.push_back(entry);
            owned[plan.State] = true;
            if (plan.Output) {
                Outputs[*plan.Output] = std::move(finish);
            }
        }
        for (ui32 i = 0; i < Outputs.size(); ++i) {
            for (ui32 j = 0; j < nodes.FinishKeyNodes.size(); ++j) {
                if (nodes.FinishResultNodes[i] == nodes.FinishKeyNodes[j]) {
                    Outputs[i].Key = j;
                    break;
                }
            }
        }
        for (ui32 i = 0; i < owned.size(); ++i) {
            if (!owned[i]) {
                Residual.push_back(layout.GetLogicalItem(i));
                if (nodes.ResidualFinishStates[i]) ResidualFinish.push_back(layout.GetLogicalItem(i));
            }
        }
    }

    void InitState(void* rawState, TUnboxedValue* const* input) override {
        try {
            for (const auto& item : Residual) {
                Layout.ReplaceItem(rawState, item, Nodes.InitResultNodes[item.LogicalIndex]->GetValue(Ctx));
            }
            for (const auto& entry : Entries) {
                entry.Init(entry.Binding, static_cast<char*>(rawState), input);
            }
        } catch (...) {
            // A teardown snapshot cannot unpack uninitialized inline AVG fields
            IncompleteState = rawState;
            throw;
        }
    }

    void UpdateState(void* rawState, TUnboxedValue* const* input) override {
        for (const auto& item : Residual) {
            Nodes.StateNodes[item.LogicalIndex]->SetValue(Ctx, Layout.CopyItem(rawState, item));
        }
        for (const auto& item : Residual) {
            Layout.ReplaceItem(rawState, item, Nodes.UpdateResultNodes[item.LogicalIndex]->GetValue(Ctx));
        }
        for (const auto& entry : Entries) {
            entry.Update(entry.Binding, static_cast<char*>(rawState), input);
        }
    }

    void ExtractState(void* rawState, TUnboxedValue* const* output) override {
        Y_DEFER {
            Layout.Destroy(rawState);
        };
        for (const auto& item : ResidualFinish) {
            Nodes.FinishStateNodes[item.LogicalIndex]->SetValue(Ctx, Layout.CopyItem(rawState, item));
        }
        for (ui32 i = 0; i < Outputs.size(); ++i) {
            if (!output[i]) {
                continue;
            }
            const auto& finish = Outputs[i];
            if (finish.Kernel) {
                *output[i] = finish.Kernel(finish.Binding, static_cast<const char*>(rawState), finish.Error, Ctx);
            } else if (finish.Key) {
                *output[i] = Nodes.FinishKeyNodes[*finish.Key]->RefValue(Ctx);
            } else {
                *output[i] = Nodes.FinishResultNodes[i]->GetValue(Ctx);
            }
        }
    }
};

std::unique_ptr<TGenericAggregation> MakeGenericAggregation(
    TComputationContext& ctx, const NDqHashOperatorCommon::TCombinerNodes& nodes,
    const TDqHashCombineTupleLayout& layout)
{
    if (!nodes.NativeAggregations.empty()) {
        return std::make_unique<TNativeAggregation>(ctx, nodes, layout);
    }
    const auto width = layout.GetItems().size();
    if (layout.GetUnboxedCount() == width) {
        return std::make_unique<TUnboxedGenericAggregation>(ctx, nodes, layout);
    }
    if (layout.GetNative64Count() == width || layout.GetNative32Count() == width || layout.GetNative16Count() == width) {
        const bool native64 = layout.GetNative64Count() == width;
        const bool native32 = layout.GetNative32Count() == width;
        if (!layout.GetValidityWordCount()) {
            if (native64) {
                return std::make_unique<TNativeGenericAggregation<ui64, false>>(ctx, nodes, layout);
            }
            if (native32) {
                return std::make_unique<TNativeGenericAggregation<ui32, false>>(ctx, nodes, layout);
            }
            return std::make_unique<TNativeGenericAggregation<ui16, false>>(ctx, nodes, layout);
        }
        if (width <= 32 && std::all_of(layout.GetItems().begin(), layout.GetItems().end(),
            [](const auto& item) { return item.Optional; }))
        {
            if (native64) {
                return std::make_unique<TNativeGenericAggregation<ui64, true>>(ctx, nodes, layout);
            }
            if (native32) {
                return std::make_unique<TNativeGenericAggregation<ui32, true>>(ctx, nodes, layout);
            }
            return std::make_unique<TNativeGenericAggregation<ui16, true>>(ctx, nodes, layout);
        }
    }
    return std::make_unique<TMixedGenericAggregation>(ctx, nodes, layout);
}

class TFastFinalize
{
private:
    struct TDestinations {
        static constexpr ui32 None = std::numeric_limits<ui32>::max();

        void Add(ui32 destination)
        {
            if (First == None) {
                First = destination;
            } else {
                Additional.push_back(destination);
            }
        }

        ui32 First = None;
        std::vector<ui32> Additional;
    };

    using TDestinationMap = std::vector<TDestinations>;

    static Y_FORCE_INLINE void StoreValue(
        TUnboxedValue&& value,
        const TDestinations& destinations,
        TUnboxedValue* const* output)
    {
        if (destinations.First == TDestinations::None) {
            return;
        }
        if (destinations.Additional.empty()) {
            if (auto* destination = output[destinations.First]) {
                *destination = std::move(value);
            }
            return;
        }

        ui32 last = output[destinations.First] ? destinations.First : TDestinations::None;
        for (const ui32 destination : destinations.Additional) {
            if (output[destination]) {
                last = destination;
            }
        }
        if (last == TDestinations::None) {
            return;
        }
        if (destinations.First != last) {
            if (auto* destination = output[destinations.First]) {
                *destination = value;
            }
        }
        for (const ui32 destinationIndex : destinations.Additional) {
            auto* destination = output[destinationIndex];
            if (!destination) {
                continue;
            }
            if (destinationIndex == last) {
                *destination = std::move(value);
                return;
            }
            *destination = value;
        }
        *output[last] = std::move(value);
    }

public:
    TFastFinalize(
        const NDqHashOperatorCommon::TCombinerNodes& nodes,
        const TDqHashCombineLayout& layout)
        : KeyLayout(layout.GetKeyLayout())
        , StateLayout(layout.GetStateLayout())
        , StateOffset(layout.GetStateOffset())
        , KeyDestinations(KeyLayout.GetItems().size())
        , StateDestinations(StateLayout.GetItems().size())
    {
        for (ui32 outputIndex = 0; outputIndex < nodes.FastFinalize.size(); ++outputIndex) {
            const auto& descriptor = nodes.FastFinalize[outputIndex];
            auto& destinations = descriptor.Source == NDqHashOperatorCommon::EFastFinalizeSource::Key
                ? KeyDestinations
                : StateDestinations;
            MKQL_ENSURE(descriptor.SourceIndex < destinations.size(),
                "Fast finalize source index is out of range");
            destinations[descriptor.SourceIndex].Add(outputIndex);
        }
    }

    Y_FORCE_INLINE void Extract(void* record, TUnboxedValue* const* output, bool unpackStrings = true) const
    {
        KeyLayout.UnpackMoveTo(record, [&](size_t index, TUnboxedValue&& value) {
            StoreValue(std::move(value), KeyDestinations[index], output);
        }, unpackStrings);
        StateLayout.UnpackMoveTo(static_cast<char*>(record) + StateOffset,
            [&](size_t index, TUnboxedValue&& value) {
                StoreValue(std::move(value), StateDestinations[index], output);
            });
    }

private:
    const TDqHashCombineTupleLayout& KeyLayout;
    const TDqHashCombineTupleLayout& StateLayout;
    size_t StateOffset;
    TDestinationMap KeyDestinations;
    TDestinationMap StateDestinations;
};

enum class EFillState
{
    Yield,
    ContinueFilling,
    Drain,
    SourceEmpty,
    SourceSkipped,
    ImmediateOutput,
};

namespace {

EFillState FetchFromStream(TUnboxedValue& inputStream, TUnboxedValueVector& inputBuffer)
{
    const auto result = inputStream.WideFetch(inputBuffer.data(), inputBuffer.size());
    EFillState sourceState;
    switch (result) {
    case NYql::NUdf::EFetchStatus::Ok:
        sourceState = EFillState::ContinueFilling;
        break;
    case NYql::NUdf::EFetchStatus::Finish:
        sourceState = EFillState::SourceEmpty;
        break;
    case NYql::NUdf::EFetchStatus::Yield:
        sourceState = EFillState::Yield;
        break;
    default:
        ythrow yexception() << "Unknown stream fetch result: " << (int)result;
    }
    return sourceState;
}

}

constexpr const size_t DefaultMemoryLimit = 128ull << 20; // if the runtime limit is zero
constexpr const float ExtraMapCapacity = 2.0; // hashmap size is target row count increased by this factor then adjusted up to a power of 2
constexpr const float MaxCompressionRatio = 32.0;
constexpr const float IncompressibleThresholdRatio = 0.9;
constexpr const size_t CombineMemorySampleRowCount = 16384ULL; // sample size for row weight estimation in Combine mode, in rows
constexpr const size_t SpillingMemorySampleRowCount = 1000ULL; // sample size for row weight estimation in Aggregate mode when trying to spill, in rows
constexpr const size_t LowerFixedRowCount = 1024ULL; // minimum viable hash table size, rows
constexpr const size_t UpperFixedRowCount = 128 * 1024ULL; // maximum hash table size, rows (fixed constant for now)
constexpr const size_t BucketBits = 7;
constexpr const size_t NumBuckets = 1ULL << BucketBits;
constexpr const size_t SpillingIoBuffer = 5_MB;
constexpr const size_t StorageArenaMinSize = 32_MB;

struct TDqHashCombineTestParams
{
    bool DisableKeyPassthrough = false;
    TTestStateCallback StateCallback;
    TTestStateSnapshotCallback StateSnapshotOnDestroy;
};

using TEqualsFunc = TDqHashCombinePackedEqual;
using THashFunc = TWideUnboxedHasherFib<true>;

class TBaseAggregationState: public TComputationValue<TBaseAggregationState>
{
protected:
    using TMap = TDqRobinHoodHashSet<char*, TEqualsFunc, TMKQLAllocator<char, EMemorySubPool::Temporary>>;

    static size_t GetStaticMaxRowCount(size_t entryPayloadSizeBytes, size_t memoryLimit) {
        size_t memoryPerRow = entryPayloadSizeBytes + static_cast<size_t>(TMap::GetCellSize() * ExtraMapCapacity);
        if (memoryPerRow >= memoryLimit) {
            return 1;
        }
        size_t dynamicResult = memoryLimit / memoryPerRow;
        if (dynamicResult > UpperFixedRowCount) {
            dynamicResult = UpperFixedRowCount;
        }
        return dynamicResult;
    }

    static size_t GetMapCapacity(size_t rowCount) {
        // TODO: Switch to CalculateRHHashTableCapacity; it tends to overshoot for smaller tables but not too much
        auto preciseCapacity = static_cast<size_t>(rowCount * ExtraMapCapacity);
        auto pow2Capacity = FastClp2(preciseCapacity);
        return pow2Capacity;
    }

    void LoadItem(TUnboxedValue* const* input)
    {
        for (auto i = 0U; i < Nodes.ItemNodes.size(); ++i) {
            // TODO: precalc unused nodes; this is too expensive to do for every row
            // if (Nodes.ItemNodes[i]->GetDependentsCount() > 0U || Nodes.PasstroughtItems[i]) {
            Nodes.ItemNodes[i]->RefValue(Ctx) = *input[i];
            // }
        }
    }

    // Does not ref values in the keyBuffer; you have to ref them manually if you want to keep them after reading the input row
    void ExtractPassthroughKey(TUnboxedValuePod* keyBuffer, TUnboxedValue* const* input)
    {
        auto keys = keyBuffer;
        for (ui32 i = 0U; i < Nodes.KeyNodes.size(); ++i) {
            auto& keyField = Nodes.KeyNodes[i]->RefValue(Ctx);
            *keys = keyField = *input[PassthroughKeysSourceItems[i]];
            keys++;
        }
    }

    // Does ref values in the keyBuffer; you have to unref them manually if you don't need to keep them after reading the input row
    // (inverse of ExtractPassthroughKey)
    void ExtractKey(TUnboxedValuePod* keyBuffer)
    {
        FillWithRefs(keyBuffer, Nodes.KeyNodes.size(), [&](size_t i) -> TUnboxedValuePod {
            auto& keyField = Nodes.KeyNodes[i]->RefValue(Ctx);
            keyField = Nodes.KeyResultNodes[i]->GetValue(Ctx);
            return keyField;
        });
    }

    struct TPerBucketSpillage {
        std::unique_ptr<TWideUnboxedValuesSpillerAdapter> SpilledState;
        std::unique_ptr<TWideUnboxedValuesSpillerAdapter> SpilledInput;
    };

    struct TTaskSpillage {
        std::vector<TPerBucketSpillage> Spillage;
        ui32 CurrentBucket = 0;
        bool CurrentBucketRead = false;
    };

    std::deque<TTaskSpillage> SpillingStack;

    ISpiller::TPtr Spiller;

    struct TSetSpillFunctions {
        size_t Column;
        TUnboxedValue Serialize;
        TUnboxedValue Deserialize;
    };
    std::vector<TSetSpillFunctions> SetSpillFunctions;

    void PrepareSetSpilling(std::vector<TType*>& spillTypes) {
        const TTypeBuilder types(Ctx.TypeEnv);
        for (const auto& state : Nodes.SetStates) {
            const size_t column = KeyTypes.size() + state.Index;
            auto*& type = spillTypes[column];
            const bool optional = type->IsOptional();
            auto* stateType = optional ? AS_TYPE(TOptionalType, type)->GetItemType() : type;
            // The cached pattern and the task can intern resource tags in different type environments
            auto* resource = types.NewResourceType(AS_TYPE(TResourceType, stateType)->GetTag());
            const auto resolve = [&](TStringBuf name, TType* argument) {
                auto* userType = types.NewTupleType({types.NewTupleType({argument}), types.NewEmptyStructType(), state.ItemType});
                TFunctionTypeInfo info;
                const auto status = Ctx.HolderFactory.GetFunctionRegistry()->FindFunctionTypeInfo(
                    Ctx.LangVer, Ctx.RuntimeSettings, Ctx.TypeEnv, Ctx.TypeInfoHelper, Ctx.CountersProvider,
                    name, userType, {}, 0, NUdf::TSourcePosition{}, Ctx.SecureParamsProvider, Ctx.LogProvider, &info);
                MKQL_ENSURE(status.IsOk(), "Failed to resolve " << name << ": " << status.GetError());
                MKQL_ENSURE(info.Implementation && info.FunctionType->GetArgumentsCount() == 1 &&
                    info.FunctionType->GetArgumentType(0)->IsSameType(*argument), "Invalid spill function " << name);
                return info;
            };
            auto serialize = resolve("Set.Serialize", resource);
            auto* serialized = serialize.FunctionType->GetReturnType();
            auto deserialize = resolve("Set.Deserialize", serialized);
            MKQL_ENSURE(deserialize.FunctionType->GetReturnType()->IsSameType(*resource), "Set spill type mismatch");
            type = optional ? types.NewOptionalType(serialized) : serialized;
            SetSpillFunctions.push_back({column, TUnboxedValuePod(serialize.Implementation.Release()),
                TUnboxedValuePod(deserialize.Implementation.Release())});
        }
    }

    size_t GetSpillRowSize() const noexcept {
        return sizeof(TUnboxedValuePod) * InputUnpackedWidth;
    }

    TCoroTask InitiateSpillingAsync()
    {
        if (!Spiller) {
            Spiller = Ctx.SpillerFactory->CreateSpiller();
        }

        MKQL_ENSURE(SpillingStack.empty(), "Spilling buckets should not have been initialized yet");
        SpillingStack.emplace_back();
        TTaskSpillage& currentSpilling = SpillingStack.back();
        currentSpilling.Spillage.resize(NumBuckets);

        const ui32 keysAndStatesWidth = KeysAndStatesType->GetElementsCount();
        for (size_t i = 0; i < NumBuckets; ++i) {
            currentSpilling.Spillage[i].SpilledState = std::make_unique<TWideUnboxedValuesSpillerAdapter>(Spiller, KeysAndStatesType, SpillingIoBuffer, Ctx.RuntimeSettings.DatumValidation.Get());
            currentSpilling.Spillage[i].SpilledInput = std::make_unique<TWideUnboxedValuesSpillerAdapter>(Spiller, InputUnpackedItemsType, SpillingIoBuffer, Ctx.RuntimeSettings.DatumValidation.Get());
        }

        [[maybe_unused]] size_t totalWritten = 0;
        [[maybe_unused]] size_t totalFlushed = 0;

        TUnboxedValueVector logicalTuple(keysAndStatesWidth);
        TArrayRef<TUnboxedValuePod> logicalPods(
            reinterpret_cast<TUnboxedValuePod*>(logicalTuple.data()), logicalTuple.size());

        const size_t pageStride = Store->AllocSize;

        for (size_t i = 0; i < NumBuckets; ++i) {
            size_t bucketEntries = 0;
            TWideUnboxedValuesSpillerAdapter& spiller = *currentSpilling.Spillage[i].SpilledState;
            TSegmentedArena::TPageEntry* page = Store->PagesByTag[i];
            while (page != nullptr) {
                char* item = static_cast<char*>(page->Page);
                for (ui32 writtenFromPage = 0; writtenFromPage < page->Used; ++writtenFromPage, item += pageStride) {
                    RecordLayout.GetKeyLayout().UnpackMove(
                        item, TArrayRef<TUnboxedValue>(logicalTuple.data(), KeyTypes.size()));
                    RecordLayout.GetStateLayout().UnpackMove(
                        item + StatesOffset,
                        TArrayRef<TUnboxedValue>(logicalTuple.data() + KeyTypes.size(), logicalTuple.size() - KeyTypes.size()));
                    for (const auto& set : SetSpillFunctions) {
                        auto& value = logicalTuple[set.Column];
                        if (value) {
                            value = set.Serialize.Run(Ctx.Builder, &value);
                        }
                    }
                    ++totalWritten;
                    ++bucketEntries;
                    auto pageFuture = spiller.WriteWideItem(logicalPods);
                    for (auto& uv : logicalTuple) {
                        uv = TUnboxedValue{};
                    }
                    if (!pageFuture.has_value()) {
                        continue;
                    }
                    while (!pageFuture->HasValue()) {
                        co_yield {};
                    }
                    spiller.AsyncWriteCompleted(pageFuture->ExtractValue());
                    ++totalFlushed;
                }
                page = page->Prev;
            }
            auto finishFuture = spiller.FinishWriting();
            if (finishFuture.has_value()) {
                ++totalFlushed;
                while (!finishFuture->HasValue()) {
                    co_yield {};
                }
                spiller.AsyncWriteCompleted(finishFuture->ExtractValue());
            }
            UDF_LOG(Logger, LogComponent, NUdf::ELogLevel::Debug, TStringBuilder() << "Spilled state bucket " << i << ": " << bucketEntries << " entries");
        }

        Map->Clear();
        StoreContainsPackedRecords = false;
        Store->Format(NumBuckets, GetSpillRowSize());
    }

    [[nodiscard]] bool InitiateSpilling()
    {
        CurrentAsyncTask = InitiateSpillingAsync();
        return CurrentAsyncTask.CheckPending();
    }

    TCoroTask FlushSpillingInputAsync()
    {
        MKQL_ENSURE(!!Spiller, "Spiller must have been created");

        [[maybe_unused]] size_t totalWritten = 0;
        [[maybe_unused]] size_t totalFlushed = 0;

        TTaskSpillage& currentSpill = SpillingStack.back();
        for (size_t i = 0; i < NumBuckets; ++i) {
            TWideUnboxedValuesSpillerAdapter& spiller = *currentSpill.Spillage[i].SpilledInput;
            TSegmentedArena::TPageEntry* page = Store->PagesByTag[i];
            while (page != nullptr) {
                TUnboxedValuePod* item = static_cast<TUnboxedValuePod*>(page->Page);
                for (ui32 writtenFromPage = 0; writtenFromPage < page->Used; ++writtenFromPage, item += InputUnpackedWidth) {
                    TArrayRef<TUnboxedValuePod> pageItems(item, InputUnpackedWidth);
                    ++totalWritten;
                    auto pageFuture = spiller.WriteWideItem(pageItems);
                    for (auto& uv : pageItems) {
                        uv.UnRef();
                        uv = TUnboxedValuePod{};
                    }
                    if (!pageFuture.has_value()) {
                        continue;
                    }
                    ++totalFlushed;
                    while (!pageFuture->HasValue()) {
                        co_yield {};
                    }
                    spiller.AsyncWriteCompleted(pageFuture->ExtractValue());
                }
                page = page->Prev;
            }
            auto finishFuture = spiller.FinishWriting();
            if (finishFuture.has_value()) {
                ++totalFlushed;
                while (!finishFuture->HasValue()) {
                    co_yield {};
                }
                spiller.AsyncWriteCompleted(finishFuture->ExtractValue());
            }
        }

        StoreContainsPackedRecords = false;
        Store->Format(NumBuckets, GetSpillRowSize());
    }

    [[nodiscard]] bool FlushSpillingInput()
    {
        if (SpillingStack.empty()) {
            return false;
        }
        CurrentAsyncTask = FlushSpillingInputAsync();
        return CurrentAsyncTask.CheckPending();
    }

    bool HasPendingSpillingBuckets()
    {
        if (SpillingStack.empty()) {
            return false;
        }
        return SpillingStack.back().CurrentBucket < NumBuckets;
    }

    TCoroTask ReadBackNextSpillingBucketAsync()
    {
        // Run aggregation on a single bucket

        // TODO: maybe reallocate?
        if (Map->GetSize() > 0) {
            Map->Clear();
        }

        TTaskSpillage& currentSpill = SpillingStack.back();

        const ui32 bucket = currentSpill.CurrentBucket;
        MKQL_ENSURE(bucket < NumBuckets, "Trying to read past the last spilling bucket");

        StoreContainsPackedRecords = true;
        Store->Format(1, RecordLayout.GetRecordSize());

        {
            TWideUnboxedValuesSpillerAdapter& stateSpiller = *currentSpill.Spillage[bucket].SpilledState;
            [[maybe_unused]] size_t readStateItems = 0;
            TUnboxedValueVector logicalTuple(KeysAndStatesWidth);
            TArrayRef<TUnboxedValue> keyAndStateArr(logicalTuple);

            while (!stateSpiller.Empty()) {
                for (auto& uv : keyAndStateArr) {
                    uv = TUnboxedValue{};
                }

                auto readFuture = stateSpiller.ExtractWideItem(keyAndStateArr);

                if (readFuture.has_value()) [[unlikely]] {
                    while (!readFuture->HasValue()) {
                        co_yield {};
                    }
                    auto stuff = readFuture->ExtractValue();
                    MKQL_ENSURE(stuff.has_value(), "A spilled blob is missing while reading back the aggregation state");
                    stateSpiller.AsyncReadCompleted(std::move(stuff.value()), Ctx.HolderFactory);
                    continue;
                }
                ++readStateItems;

                for (const auto& set : SetSpillFunctions) {
                    auto& value = logicalTuple[set.Column];
                    if (value) {
                        value = set.Deserialize.Run(Ctx.Builder, &value);
                    }
                }
                const ui64 hash = Hasher(reinterpret_cast<TUnboxedValuePod*>(logicalTuple.data()));
                Store->Alloc(0, [&](char* record) {
                    RecordLayout.PackAndInsert(keyAndStateArr, record, [&] {
                        bool isNew = false;
                        Map->Insert(record, GlobalHashToRhItemHash(hash), isNew);
                        MKQL_ENSURE(isNew, "Every key in the spilled state must be unique");
                    });
                });
            }
        }

        {
            // Read the saved input
            TWideUnboxedValuesSpillerAdapter& inputSpiller = *currentSpill.Spillage[bucket].SpilledInput;
            std::vector<TUnboxedValue> input;
            input.resize(InputUnpackedWidth);
            TArrayRef<TUnboxedValue> inputArr(input);
            std::vector<TUnboxedValue*> inputPtrs;
            for (auto& uv : input) {
                inputPtrs.push_back(&uv);
            }

            [[maybe_unused]] size_t readInputItems = 0;
            while (!inputSpiller.Empty()) {
                auto readFuture = inputSpiller.ExtractWideItem(inputArr);
                if (readFuture.has_value()) {
                    while (!readFuture->HasValue()) {
                        co_yield {};
                    }
                    auto stuff = readFuture->ExtractValue();
                    MKQL_ENSURE(stuff.has_value(), "A spilled blob is missing while reading back spilled input rows");
                    inputSpiller.AsyncReadCompleted(std::move(stuff.value()), Ctx.HolderFactory);
                    continue;
                }
                ++readInputItems;

                LoadItem(inputPtrs.data());
                ExtractKey(TempKeyBuffer.data());
                Y_DEFER {
                    for (auto& key : TempKeyBuffer) {
                        key.UnRef();
                    }
                };

                // TODO: Checkpoint: ensure RefCounts are == 1

                bool isNew = false;
                auto* record = FindOrInsertRecord(TempKeyBuffer, Hasher(TempKeyBuffer.data()), 0, isNew);
                auto* statePtr = record + StatesOffset;

                if (isNew) {
                    GenericAggregation->InitState(statePtr, inputPtrs.data());
                } else {
                    GenericAggregation->UpdateState(statePtr, inputPtrs.data());
                }

                if (isNew) {
                    CheckAutoGrowMap(true);
                    if (Map->GetSize() > MaxRowCount) {
                        throw TMemoryLimitExceededException();
                    }
                }
            }
        }

        ++currentSpill.CurrentBucket;
        DrainArenaIterator = Store->Iterator();
        CallTestStateCallback();
    }

    [[nodiscard]] bool ReadBackNextSpillingBucket()
    {
        CurrentAsyncTask = ReadBackNextSpillingBucketAsync();
        return CurrentAsyncTask.CheckPending();
    }

    void CheckAutoGrowMap(const bool hasMemoryForProcessing)
    {
        if (MapAutoGrowEnabled && !MapAutoGrowLimitReached && Map->GetSize() >= MaxRowCount) {
            if (hasMemoryForProcessing) {
                try {
                    Map->CheckGrow();
                    MaxRowCount = Map->GetCapacity() / 2;
                    return;
                }
                catch(const TMemoryLimitExceededException& e) {
                }
            }

            MapAutoGrowLimitReached = true;
            // Slow, but still better than spilling or crashing
            MaxRowCount = Map->GetCapacity() / 1.3;
        }
    }

    Y_FORCE_INLINE void LoadItemAndKey(TUnboxedValue* const* input, TUnboxedValuePod* const keyBuffer) {
        LoadItem(input);
        if (PassthroughKeys) {
            ExtractPassthroughKey(keyBuffer, input);
        } else {
            ExtractKey(keyBuffer);
        }
    }

    Y_FORCE_INLINE void DiscardComputedKey(TArrayRef<TUnboxedValuePod> keyBuf)
    {
        if (!PassthroughKeys) {
            for (TUnboxedValuePod& k : keyBuf) {
                k.UnRef();
            }
        }
    }

    void PassthroughFetchedRow(TUnboxedValue* const* input, TUnboxedValue* const* output) {
        TArrayRef<TUnboxedValuePod> keyBuf(TempKeyBuffer);

        LoadItemAndKey(input, keyBuf.data());
        Y_DEFER { DiscardComputedKey(keyBuf); };

        if (!Nodes.NativeAggregations.empty()) {
            auto* state = NativeBypassState.data();
            RecordLayout.GetStateLayout().Clear(state);
            Y_DEFER { RecordLayout.GetStateLayout().Destroy(state); };
            GenericAggregation->InitState(state, input);
            for (ui32 i = 0; i < keyBuf.size(); ++i) {
                Nodes.FinishKeyNodes[i]->SetValue(Ctx, TUnboxedValue(keyBuf[i]));
            }
            GenericAggregation->ExtractState(state, output);
            return;
        }

        {
            auto stateNodesIter = Nodes.InitResultNodes.begin();
            std::for_each(Nodes.FinishStateNodes.cbegin(), Nodes.FinishStateNodes.cend(),
                [&](IComputationExternalNode* item){ item->SetValue(Ctx, (*stateNodesIter++)->GetValue(Ctx)); });
        }
        {
            auto keyNodesIter = Nodes.KeyNodes.begin();
            std::for_each(Nodes.FinishKeyNodes.cbegin(), Nodes.FinishKeyNodes.cend(),
                [&](IComputationExternalNode* item){ item->SetValue(Ctx, (*keyNodesIter++)->GetValue(Ctx)); });
        }

        TUnboxedValue* const* outputIter = output;

        for (const auto& node : Nodes.FinishResultNodes) {
            if (const auto out = *outputIter++) {
                *out = node->GetValue(Ctx);
            }
        }
    }

    Y_NO_INLINE char* CreateRecord(TArrayRef<TUnboxedValuePod> keyBuf, ui32 bucketId,
        TArrayRef<const TDqHashCombineString> strings) {
        return Store->Alloc(bucketId, [&](char* record) {
            RecordLayout.GetStateLayout().Clear(record + StatesOffset);
            RecordLayout.GetKeyLayout().PackWithRefs(keyBuf, record, strings);
        });
    }

    Y_FORCE_INLINE char* FindOrInsertRecord(TArrayRef<TUnboxedValuePod> keyBuf, ui64 hash, ui32 bucketId, bool& isNew,
        TArrayRef<const TDqHashCombineString> strings = {}, char* candidate = nullptr) {
        const auto& keyLayout = RecordLayout.GetKeyLayout();
        // Displacement and growth move cells, but the arena keys stay put
        if (candidate && keyLayout.EqualsLogical(candidate, keyBuf, strings)) {
            isNew = false;
            return candidate;
        }

        const ui32 rhHash = GlobalHashToRhItemHash(hash);
        auto mapIt = Map->InsertWithEqual(reinterpret_cast<char*>(keyBuf.data()), rhHash,
            isNew, [&](char* stored, [[maybe_unused]] char* probe) {
#ifndef NDEBUG
                MKQL_ENSURE(probe == reinterpret_cast<char*>(keyBuf.data()), "Unexpected aggregation probe key");
#endif
                return keyLayout.EqualsLogical(stored, keyBuf, strings);
            }, [&](char*) {
                return CreateRecord(keyBuf, bucketId, strings);
            });
        return Map->GetKeyValue(mapIt);
    }

    ui64 HashKeyWithStrings(TArrayRef<const TUnboxedValuePod> values, TArrayRef<const TDqHashCombineString> strings) const {
        return Hasher.HashValues([&](size_t index) -> std::optional<NUdf::THashType> {
            if (Nodes.NativeStringKeys[index]) {
                const auto& string = strings[index];
                return string.HasValue() ? std::optional{NUdf::GetStringHash(string.AsStringRef())} : std::nullopt;
            }
            return values[index] ? std::optional{NUdf::GetValueHash(KeyTypes[index].first, values[index])} : std::nullopt;
        });
    }

    EFillState ProcessFetchedRow(TUnboxedValue* const* input) {
        TArrayRef<TUnboxedValuePod> keyBuf(TempKeyBuffer);
        LoadItemAndKey(input, keyBuf.data());
        Y_DEFER { DiscardComputedKey(keyBuf); };
        return ProcessFetchedRow(input, keyBuf, Hasher(keyBuf.data()));
    }

    Y_FORCE_INLINE EFillState ProcessPrefetchedRow(size_t slot, char* candidate = nullptr) {
        auto* row = PrefetchRows.data() + slot * InputUnpackedWidth;
        for (size_t i = 0; i < InputUnpackedWidth; ++i) {
            PrefetchRowPtrs[i] = &row[i];
        }
        TArrayRef<TUnboxedValuePod> keyBuf(PrefetchKeys.data() + slot * KeyTypes.size(), KeyTypes.size());
        const auto* strings = PrefetchStringKeys.empty() ? nullptr : PrefetchStringKeys.data() + slot * KeyTypes.size();
        LoadItem(PrefetchRowPtrs.data());
        for (ui32 i = 0U; i < Nodes.KeyNodes.size(); ++i) {
            Nodes.KeyNodes[i]->RefValue(Ctx) = keyBuf[i];
        }
        const auto result = ProcessFetchedRow(PrefetchRowPtrs.data(), keyBuf, PrefetchHashes[slot], strings, candidate);
        std::fill_n(row, InputUnpackedWidth, TUnboxedValue());
        return result;
    }

    EFillState ProcessFetchedRow(TUnboxedValue* const* input, TArrayRef<TUnboxedValuePod> keyBuf, ui64 hash,
        const TDqHashCombineString* stringData = nullptr, char* candidate = nullptr) {
        const TArrayRef<const TDqHashCombineString> strings(stringData, stringData ? keyBuf.size() : 0);
        ui64 bucketId = 0;
        if (EnableSpilling) {
            // Lower 16 bits of the same hash value are used by the hash shuffle connection to distribute keys among tasks,
            // so we can't use these (even with the hash seed).
            // Another solution would be to rehash using a different function but shifted bits are uniform enough.
            // Actual hashmap items are using the upper 32 bits.
            bucketId = (hash >> 16) & ((1ull << BucketBits) - 1ull);
        }

        if (!SpillingStack.empty()) {
            auto* rowBuffer = Store->Alloc<TUnboxedValuePod>(bucketId, [&](TUnboxedValuePod* row) {
                FillWithRefs(row, InputUnpackedWidth, [&](size_t i) -> TUnboxedValuePod {
                    if (!strings.empty() && NativeInputKeys[i]) {
                        return strings[*NativeInputKeys[i]].ToValue().Release();
                    }
                    return *input[i];
                });
            });
            if (SampleSpillingInput) {
                auto estimated = EstimateUvPackSize(
                    TArrayRef<const TUnboxedValuePod>(rowBuffer, InputUnpackedWidth),
                    InputUnpackedItemsType->GetElements());

                if (!estimated) {
                    SampledInputRealMemoryUsage = 0;
                    SampleSpillingInput = false;
                } else {
                    SampledInputRealMemoryUsage += *estimated;
                    if ((++SampledInputRows) >= SpillingMemorySampleRowCount) {
                        SampleSpillingInput = false;
                        double mult = static_cast<double>(SampledInputRealMemoryUsage) / SampledInputRows;
                        mult /= GetSpillRowSize();
                        InputRowMemoryUsageMultiplier = mult;
                    }
                }
            }

            if (!HasMemoryForProcessing() && Store->GetUsedMem() * InputRowMemoryUsageMultiplier.value_or(1.0) > StorageArenaMinSize) {
                if (FlushSpillingInput()) {
                    return EFillState::Yield;
                }
            }
            return EFillState::ContinueFilling;
        }

        bool isNew = false;
        auto* record = FindOrInsertRecord(keyBuf, hash, bucketId, isNew, strings, candidate);
        auto* statePtr = record + StatesOffset;

        if (isNew) {
            GenericAggregation->InitState(statePtr, input);
        } else {
            GenericAggregation->UpdateState(statePtr, input);
        }

        auto canFitMoreKeys = [&]() -> bool {
            if (isNew) {
                const bool hasMemoryForProcessing = HasMemoryForProcessing();
                CheckAutoGrowMap(hasMemoryForProcessing);
                if (Map->GetSize() >= MaxRowCount) {
                    return false;
                }
                if (IsAggregation && !EnableSpilling) {
                    // There is still space in the hashmap but we have no choice but to raise an OOM if/when the memory runs out.
                    // So we don't check for yellow zone in this case.
                    return true;
                }
                if (!hasMemoryForProcessing && Map->GetSize() >= LowerFixedRowCount) {
                    return false;
                }
            }
            return true;
        };

        if (!canFitMoreKeys()) {
            if (!IsAggregation) {
                if (OpenDrain()) {
                    return EFillState::Yield;
                }
                return EFillState::Drain;
            } else if (EnableSpilling) {
                if (InitiateSpilling()) {
                    return EFillState::Yield;
                }
                return EFillState::ContinueFilling;
            } else {
                throw TMemoryLimitExceededException();
            }
        }

        if (IsAggregation && EnableSpilling && SpillingTime()) {
            // The SpillingTime() limit is presumably lower than the yellow zone
            // so it can trigger separately, earlier than !HasMemoryForProcessing()
            if (InitiateSpilling()) {
                return EFillState::Yield;
            }
        }

        return EFillState::ContinueFilling;
    }

    Y_FORCE_INLINE bool CanPrefetch() const {
        return PassthroughKeys && SpillingStack.empty() && !BypassActivated;
    }

    Y_FORCE_INLINE void PreparePrefetchKey(size_t slot, const TUnboxedValue* row, const TDqHashCombineString* strings = nullptr) {
        TUnboxedValuePod* keySlot = PrefetchKeys.data() + slot * KeyTypes.size();
        for (ui32 i = 0; i < KeyTypes.size(); ++i) {
            keySlot[i] = row[PassthroughKeysSourceItems[i]];
        }

        if (strings) {
            PrefetchHashes[slot] = HashKeyWithStrings({keySlot, KeyTypes.size()}, {strings, KeyTypes.size()});
        } else {
            PrefetchHashes[slot] = Hasher(keySlot);
        }
    }

    void CollectPrefetchRow(TUnboxedValue* const* input) {
        auto* row = PrefetchRows.data() + PrefetchCount * InputUnpackedWidth;
        for (size_t i = 0; i < InputUnpackedWidth; ++i) {
            row[i] = *input[i];
        }
        PreparePrefetchKey(PrefetchCount, row);
        ++PrefetchCount;
    }

    EFillState FinishInput() {
        SourceEmpty = true;
        if (OpenDrain()) {
            return EFillState::Yield;
        }
        return EFillState::SourceEmpty;
    }

    EFillState ProcessPrefetchBatch() {
        if (!PrefetchPos) {
            for (size_t slot = 0; slot < PrefetchCount; ++slot) {
                Map->Prefetch(GlobalHashToRhItemHash(PrefetchHashes[slot]));
            }
        }

        while (PrefetchPos < PrefetchCount) {
            const auto result = ProcessPrefetchedRow(PrefetchPos++);
            if (result != EFillState::ContinueFilling) {
                return result;
            }
        }

        PrefetchCount = 0;
        PrefetchPos = 0;
        if (PrefetchSourceEmptyPending) {
            PrefetchSourceEmptyPending = false;
            return FinishInput();
        }
        return EFillState::ContinueFilling;
    }

    bool HasPendingPrefetchBatch() const {
        return PrefetchPos;
    }

    void ProcessKeylessRow(TUnboxedValue* const* input) {
        ++InputRows;
        if (!AllStatesNative) {
            LoadItem(input);
        }
        if (KeylessState) {
            GenericAggregation->UpdateState(KeylessState, input);
        } else {
            KeylessState = CreateRecord({}, 0, {}) + StatesOffset;
            GenericAggregation->InitState(KeylessState, input);
        }
    }

    EFillState ProcessKeyedRow(TUnboxedValue* const* input) {
        ++InputRows;
        if (CanPrefetch()) {
            CollectPrefetchRow(input);
            return PrefetchCount == DqAggregationPrefetchBatchSize ? ProcessPrefetchBatch() : EFillState::ContinueFilling;
        }
        return ProcessFetchedRow(input);
    }

    EFillState ProcessInputFinished() {
        if (PrefetchCount) {
            PrefetchSourceEmptyPending = true;
            return ProcessPrefetchBatch();
        }
        return FinishInput();
    }

public:
    using TBase = TComputationValue<TBaseAggregationState>;

    std::vector<ui32> PassthroughKeysSourceItems;
    bool PassthroughKeys = false;

    TBaseAggregationState(
        TMemoryUsageInfo* memInfo, TComputationContext& ctx, NYql::NUdf::TLoggerPtr logger, NYql::NUdf::TLogComponentId logComponent,
        size_t memoryLimit, size_t inputUnpackedWidth,
        const NDqHashOperatorCommon::TCombinerNodes& nodes, ui32 wideFieldsIndex, const TKeyTypes& keyTypes,
        const std::vector<TType*>& keyItemTypes,
        const std::vector<TType*>& stateItemTypes,
        const bool forLLVM,
        const bool isAggregator,
        const bool enableSpilling,
        const bool supportsBypass,
        const TDqHashCombineTestParams& testParams,
        bool nativeStrings = false
    )
        : TBase(memInfo)
        , Ctx(ctx)
        , Logger(logger)
        , LogComponent(logComponent)
        , MemoryLimit(memoryLimit)
        , ForLLVM(forLLVM)
        , IsAggregation(isAggregator)
        , Keyless(keyTypes.empty())
        , AllStatesNative(!nodes.NativeAggregations.empty() && nodes.NativeAggregations.size() == nodes.StateNodes.size())
        , EnableSpilling(!Keyless && enableSpilling && ctx.SpillerFactory &&
            (nodes.SetStates.empty() || ctx.BridgeMode == NUdf::EBridgeMode::None))
        , InputUnpackedWidth(inputUnpackedWidth)
        , Nodes(nodes)
        , WideFieldsIndex(wideFieldsIndex)
        , KeyTypes(keyTypes)
        , RecordLayout(keyItemTypes, stateItemTypes,
            nativeStrings && isAggregator && !testParams.DisableKeyPassthrough ? nodes.NativeStringKeys : std::vector<bool>{},
            nodes.GetNativeAvgStates(), &ctx.HolderFactory)
        , Hasher(THashFunc(KeyTypes, Keyless ? 0 : GetInstanceSeed(this)))
        , Equals(TEqualsFunc(&RecordLayout.GetKeyLayout()))
        , Draining(false)
        , SourceEmpty(false)
        , CanBypass(!Keyless && !isAggregator && supportsBypass)
        , TestParams(testParams)
    {
        TempKeyBuffer.resize(KeyTypes.size(), {});
        if (RecordLayout.GetKeyLayout().GetStringCount()) {
            NativeInputKeys.resize(InputUnpackedWidth);
            for (ui32 k = 0; k < KeyTypes.size(); ++k) {
                if (Nodes.NativeStringKeys[k]) {
                    NativeInputKeys[Nodes.NativeStringKeySources[k]] = k;
                }
            }
        }

        if (!Keyless) {
            InitMap();
        }

        if (!Keyless && IsAggregation && !TestParams.DisableKeyPassthrough) {
            std::vector<ui32> keySourceItems;
            for (const auto& node : Nodes.KeyResultNodes) {

                ui32 itemIndex = 0;
                for (const auto& keyNode : Nodes.ItemNodes) {
                    if (keyNode == node) {
                        keySourceItems.push_back(itemIndex);
                        break;
                    }
                    ++itemIndex;
                }
            }
            if (keySourceItems.size() == Nodes.KeyResultNodes.size()) {
                PassthroughKeys = true;
                PassthroughKeysSourceItems = keySourceItems;
            }
        }

        std::vector<TType*> keyAndStateTypesVec = keyItemTypes;

        GenericAggregation = MakeGenericAggregation(Ctx, Nodes, RecordLayout.GetStateLayout());
        if (!Nodes.NativeAggregations.empty()) {
            if (CanBypass) {
                NativeBypassState.resize((RecordLayout.GetStateLayout().GetSize() + sizeof(TUnboxedValuePod) - 1) / sizeof(TUnboxedValuePod));
            }
            UDF_LOG(Logger, LogComponent, NUdf::ELogLevel::Debug, TStringBuilder()
                << "DqHash native aggregates=" << Nodes.NativeAggregations.size()
                << " residual states=" << Nodes.StateNodes.size() - Nodes.NativeAggregations.size());
        }
        keyAndStateTypesVec.insert(keyAndStateTypesVec.end(), stateItemTypes.begin(), stateItemTypes.end());
        if (EnableSpilling && !Nodes.SetStates.empty()) {
            PrepareSetSpilling(keyAndStateTypesVec);
        }

        // v1 native accumulators preserve the logical layout used by direct projections
        if (!Nodes.FastFinalize.empty() && Nodes.GetNativeAvgStates().empty()) {
            FastFinalizer = std::make_unique<TFastFinalize>(Nodes, RecordLayout);
            UDF_LOG(Logger, LogComponent, NUdf::ELogLevel::Debug, TStringBuilder()
                << "DqHash fast finalize enabled for " << Nodes.FastFinalize.size() << " outputs");
        } else {
            UDF_LOG(Logger, LogComponent, NUdf::ELogLevel::Debug, TStringBuilder()
                << "DqHash fast finalize disabled: " << Nodes.FastFinalizeError);
        }

        KeysAndStatesType = TMultiType::Create(keyAndStateTypesVec.size(), keyAndStateTypesVec.data(), ctx.TypeEnv);
        KeysAndStatesWidth = keyAndStateTypesVec.size();

        StatesOffset = RecordLayout.GetStateOffset();
        const size_t spillRowSize = EnableSpilling ? GetSpillRowSize() : 0;
        Store = std::make_unique<TStore>(GetDqHashCombineArenaPageSize(RecordLayout.GetRecordSize(), spillRowSize));

        PrepareForNewBatch();

        if (PassthroughKeys) {
            PrefetchRows.resize(DqAggregationPrefetchBatchSize * InputUnpackedWidth);
            PrefetchKeys.resize(DqAggregationPrefetchBatchSize * KeyTypes.size());
            if (RecordLayout.GetKeyLayout().GetStringCount()) {
                PrefetchStringKeys.resize(DqAggregationPrefetchBatchSize * KeyTypes.size());
            }
            PrefetchHashes.resize(DqAggregationPrefetchBatchSize);
            PrefetchRowPtrs.resize(InputUnpackedWidth);
        }
    }

    bool IsDraining() {
        // Update isDrainingMethodAddr in the LLVM IR if virtualized
        return Draining;
    }

    bool IsSourceEmpty() {
        // Update isSourceEmptyMethodAddr in the LLVM IR if virtualized
        return SourceEmpty;
    }

    bool RunCurrentAsyncTask() {
        return CurrentAsyncTask();
    }

    virtual ~TBaseAggregationState() {
        if (TestParams.StateSnapshotOnDestroy && StoreContainsPackedRecords && !Draining) {
            auto iterator = Store->Iterator();
            while (void* record = iterator.Next()) {
                const auto* state = static_cast<const char*>(record) + StatesOffset;
                if (!GenericAggregation->CanSnapshot(state)) {
                    continue;
                }
                std::vector<TUnboxedValue> values(Nodes.StateNodes.size());
                RecordLayout.GetStateLayout().UnpackCopy(state, values);
                TestParams.StateSnapshotOnDestroy(std::move(values));
            }
        }
        PrefetchRows.clear();
        if (ForLLVM) {
            // LLVM code doesn't ref inputs so we need to just forget the contents of the input buffer without unref-ing
            for (TUnboxedValue& val : InputBuffer) {
                static_cast<TUnboxedValuePod&>(val) = TUnboxedValuePod{};
            }
        }
        ReleaseAggregationsFromArena();
        CleanupCurrentContext();
    }

    virtual NUdf::EFetchStatus TryDrain(TUnboxedValue* const* output) = 0;
    virtual TUnboxedValue* const* GetInputBuffer() = 0;
    virtual TUnboxedValueVector& GetDenseInputBuffer() = 0;
    virtual EFillState ProcessInput(EFillState sourceState, TUnboxedValue* const* output) = 0;

protected:
    void CallTestStateCallback() {
        if (!TestParams.StateCallback) {
            return;
        }
        TestParams.StateCallback({
            .BypassActivated = BypassActivated,
            .FastFinalizeEnabled = bool(FastFinalizer),
            .NativeStringKeyCount = RecordLayout.GetKeyLayout().GetStringCount(),
            .SpillingBucketsRead = SpillingStack.empty() ? 0 : SpillingStack.back().CurrentBucket,
            .InputRowMemoryUsageMultiplier = InputRowMemoryUsageMultiplier,
        });
    }

    Y_FORCE_INLINE void FinalizeRecord(void* record, TUnboxedValue* const* output, bool unpackStrings = true)
    {
        // Spill replay restores packed records before either drain path reaches here
        Y_DEBUG_ABORT_UNLESS(Draining && StoreContainsPackedRecords);
        if (FastFinalizer) {
            FastFinalizer->Extract(record, output, unpackStrings);
        } else {
            RecordLayout.GetKeyLayout().UnpackMoveTo(record, [&](size_t index, TUnboxedValue&& value) {
                Nodes.FinishKeyNodes[index]->SetValue(Ctx, std::move(value));
            }, unpackStrings);
            GenericAggregation->ExtractState(static_cast<char*>(record) + StatesOffset, output);
        }
    }

    void InitMap() {
        if (IsAggregation) {
            MaxRowCount = 64ULL * 1024;
            MapAutoGrowEnabled = true;
        } else {
            const auto staticMemorySize = RecordLayout.GetStaticMemorySize();
            IsEstimating = !staticMemorySize;
            MaxRowCount = IsEstimating ? CombineMemorySampleRowCount : GetStaticMaxRowCount(*staticMemorySize, MemoryLimit);
        }
        MaxRowCount = TryAllocMapForRowCount(MaxRowCount);
    }

    size_t TryAllocMapForRowCount(size_t rowCount)
    {
        // Avoid reallocating the map
        // TODO: although Clear()-ing might be actually more expensive than reallocation
        if (Map) {
            const size_t oldCapacity = Map->GetCapacity();
            size_t newCapacity = GetMapCapacity(rowCount);
            if (newCapacity <= oldCapacity) {
                Map->Clear();
                return rowCount;
            }
            Map.Reset(nullptr);
        }

        auto tryAlloc = [this](size_t rows) -> bool {
            size_t newCapacity = GetMapCapacity(rows);
            try {
                Map.Reset(new TMap(Equals, newCapacity));
                if (!HasMemoryForProcessing()) {
                    Map.Reset(nullptr);
                    return false;
                }
                return true;
            }
            catch (TMemoryLimitExceededException) {
            }
            return false;
        };

        while (rowCount > LowerFixedRowCount) {
            if (tryAlloc(rowCount)) {
                return rowCount;
            }
            rowCount = rowCount / 2;
        }

        // This can emit uncaught TMemoryLimitExceededException if we can't afford even a tiny map
        size_t smallCapacity = GetMapCapacity(LowerFixedRowCount);
        Map.Reset(new TMap(Equals, smallCapacity));
        return LowerFixedRowCount;
    }

    void UpdateRowLimitFromSample()
    {
        if (Incompressible) {
            return;
        }

        // If we have achieved a "good" compression ratio (defined by a constant) then we probably don't need to resize the map further
        // The compression ratio is the amount of input keys vs. the amount of unique input keys;
        // we only check this at most once, after counting input rows from the state initialization up to the moment the hash map starts to drain.
        if (!Map->GetSize() || (static_cast<double>(InputRows) / Map->GetSize() >= MaxCompressionRatio)) {
            return;
        }

        size_t totalMem = 0;
        bool unbounded = false;

        for (auto mapIter = Map->Begin(); mapIter != Map->End() && !unbounded; Map->Advance(mapIter)) {
            if (!Map->IsValid(mapIter)) {
                continue;
            }
            auto* entry = Map->GetKeyValue(mapIter);
            auto entryMem = RecordLayout.EstimateMemorySize(entry);
            if (!entryMem.has_value()) {
                unbounded = true;
                break;
            }
            totalMem += entryMem.value();
        }

        if (!unbounded && totalMem > 0) {
            const size_t averageMem = totalMem / Map->GetSize() + (totalMem % Map->GetSize() != 0);
            MaxRowCount = GetStaticMaxRowCount(averageMem, MemoryLimit);
        }
        // If we can't guess the memory usage, we'll keep the same small table; it's 0.25MB for 16K 16-byte cells currently, no need to shrink it further
    }

    void PrepareForNewBatch()
    {
        if (CanBypass && Incompressible) {
            IsEstimating = false;
            BypassActivated = true;
            CallTestStateCallback();
            Map.Reset();
            Store->Clear();
            return;
        }

        if (!Keyless && Map->GetSize() != 0) {
            if (IsEstimating && !SourceEmpty) {
                IsEstimating = false;
                MaxRowCount = TryAllocMapForRowCount(MaxRowCount);
            } else {
                Map->Clear();
            }
        }
        Store->Clear();
        StoreContainsPackedRecords = true;
        Store->Format(EnableSpilling ? NumBuckets : 1, RecordLayout.GetRecordSize());

    }

    [[nodiscard]] bool OpenDrain() {
        // This can start an async task which gets completed after another call to ProcessInput()
        // So we must yield if OpenDrain() returns true
        if (CanBypass && !CompressibilityChecked) {
            CompressibilityChecked = true;
            Incompressible = !SourceEmpty && Map->GetSize() &&
                InputRows * IncompressibleThresholdRatio <= Map->GetSize();
        }
        if (!SourceEmpty && IsEstimating && Map->GetSize() > 0) {
            UpdateRowLimitFromSample();
        }
        Draining = true;
        KeylessState = nullptr;
        if (!IsAggregation || SpillingStack.empty()) {
            DrainArenaIterator = Store->Iterator();
        } else {
            DrainArenaIterator = {};
        }
        return FlushSpillingInput();
    }

    [[nodiscard]] bool CheckRefillFromPendingBuckets()
    {
        if (SpillingStack.empty()) {
            return false;
        }

        while (HasPendingSpillingBuckets()) {
            if (ReadBackNextSpillingBucket()) {
                return true;
            }
            if (DrainArenaIterator.Valid) {
                break;
            }
        }

        return false;
    }

    void ReleaseAggregationsFromArena()
    {
        if (StoreContainsPackedRecords) {
            // Either not yet spilling or already draining
            if (!Draining || !DrainArenaIterator.Valid) {
                DrainArenaIterator = Store->Iterator();
            }
            while (void* tuple = DrainArenaIterator.Next()) {
                RecordLayout.Destroy(tuple);
            }
        } else if (!SpillingStack.empty()) {
            // Release input tuples not yet flushed to disk
            DrainArenaIterator = Store->Iterator();
            while (void* tuple = DrainArenaIterator.Next()) {
                TUnboxedValue* uv = static_cast<TUnboxedValue*>(tuple);
                for (size_t i = 0; i < InputUnpackedWidth; ++i, ++uv) {
                    uv->UnRef();
                }
            }
        }

        if (Map) {
            Map = nullptr;
        }
        Store->Clear();
    }

    TComputationContext& Ctx;
    NYql::NUdf::TLoggerPtr Logger;
    NYql::NUdf::TLogComponentId LogComponent;

    TUnboxedValueVector EmptyUVs;

    size_t MemoryLimit;
    const bool ForLLVM;
    const bool IsAggregation;
    const bool Keyless;
    const bool AllStatesNative;
    const bool EnableSpilling;

    bool BypassActivated = false;
    bool Incompressible = false;
    bool CompressibilityChecked = false;
    bool IsEstimating = false;

    size_t EstimateBatchSize = 0;
    size_t MaxRowCount = 0;
    size_t InitialMapCapacity = 0;
    bool MapAutoGrowEnabled = false;
    bool MapAutoGrowLimitReached = false;

    size_t InputUnpackedWidth;
    const NDqHashOperatorCommon::TCombinerNodes& Nodes;
    const ui32 WideFieldsIndex;
    std::unique_ptr<TGenericAggregation> GenericAggregation;
    std::vector<TUnboxedValuePod> NativeBypassState;
    const TKeyTypes& KeyTypes;
    TMultiType* InputUnpackedItemsType;
    ui32 KeysAndStatesWidth;
    TMultiType* KeysAndStatesType;
    TDqHashCombineLayout RecordLayout;
    std::unique_ptr<TFastFinalize> FastFinalizer;
    THashFunc const Hasher;
    TEqualsFunc const Equals;
    using TStore = TSegmentedArena;
    std::unique_ptr<TStore> Store;
    bool StoreContainsPackedRecords = true;
    TSegmentedArena::TIterator DrainArenaIterator;
    char* KeylessState = nullptr;
    THolder<TMap> Map;
    std::vector<TUnboxedValuePod> TempKeyBuffer;
    std::vector<std::optional<ui32>> NativeInputKeys;
    TUnboxedValueVector InputBuffer;
    size_t StatesOffset;
    bool Draining;
    bool SourceEmpty;

    bool SampleSpillingInput = true;
    size_t SampledInputRows = 0;
    size_t SampledInputRealMemoryUsage = 0;
    std::optional<double> InputRowMemoryUsageMultiplier;

    ui64 InputRows = 0;
    size_t OutputRows = 0;

    TCoroTask CurrentAsyncTask;

    const bool CanBypass;
    const TDqHashCombineTestParams TestParams;

    size_t PrefetchCount = 0;
    size_t PrefetchPos = 0; // Nonzero between calls only if batch processing was interrupted.
    bool PrefetchSourceEmptyPending = false;

    TUnboxedValueVector PrefetchRows;
    std::vector<TUnboxedValuePod, TMKQLAllocator<NUdf::TUnboxedValuePod>> PrefetchKeys;
    std::vector<TDqHashCombineString> PrefetchStringKeys;
    std::vector<ui64> PrefetchHashes;
    std::vector<TUnboxedValue*> PrefetchRowPtrs;
};

class TWideAggregationState: public TBaseAggregationState
{
public:
    TWideAggregationState(
        TMemoryUsageInfo* memInfo,
        TComputationContext& ctx,
        NYql::NUdf::TLoggerPtr logger,
        NYql::NUdf::TLogComponentId logComponent,
        NYql::NUdf::TCounter& outputRowCounter,
        size_t memoryLimit,
        size_t inputWidth,
        size_t outputWidth,
        const NDqHashOperatorCommon::TCombinerNodes& nodes,
        ui32 wideFieldsIndex,
        const TKeyTypes& keyTypes,
        const std::vector<TType*>& inputItemTypes,
        const std::vector<TType*>& keyItemTypes,
        const std::vector<TType*>& stateItemTypes,
        const bool forLLVM,
        const bool isAggregator,
        const bool enableSpilling,
        const TDqHashCombineTestParams& testParams
    )
        : TBaseAggregationState(
            memInfo, ctx, logger, logComponent, memoryLimit, inputWidth, nodes, wideFieldsIndex, keyTypes,
            keyItemTypes, stateItemTypes, forLLVM, isAggregator, enableSpilling, true, testParams
        )
        , OutputRowCounter(outputRowCounter)
        , StartMoment(TInstant::Now()) // Temporary. Helps correlate debug outputs with SVGs
        , OutputWidth(outputWidth)
    {
        InputBuffer.resize(inputWidth, TUnboxedValuePod());
        std::transform(InputBuffer.begin(), InputBuffer.end(), Ctx.WideFields.data() + WideFieldsIndex, [&](TUnboxedValue& val) {
            return &val;
        });

        OutputBuffer.resize(outputWidth, TUnboxedValuePod());
        OutputPtrs.resize(outputWidth, nullptr);
        std::transform(OutputBuffer.begin(), OutputBuffer.end(), OutputPtrs.begin(), [&](TUnboxedValue& val) {
            return &val;
        });

        InputUnpackedItemsType = TMultiType::Create(inputItemTypes.size(), inputItemTypes.data(), ctx.TypeEnv);
    }

    TUnboxedValue* const* GetInputBuffer() override {
        return HasPendingPrefetchBatch() ? nullptr : Ctx.WideFields.data() + WideFieldsIndex;
    }

    TUnboxedValueVector& GetDenseInputBuffer() override {
        return HasPendingPrefetchBatch() ? EmptyUVs : InputBuffer;
    }

    TUnboxedValue* GetDenseInputBufferDirect() {
        return HasPendingPrefetchBatch() ? nullptr : InputBuffer.data();
    }

    TUnboxedValue* GetDenseOutputBufferDirect() {
        auto result = OutputBuffer.data();
        return result;
    }

    EFillState ProcessInput(EFillState sourceState, TUnboxedValue* const* output) override {
        return ProcessInputInternal(sourceState, output);
    }

    EFillState ProcessInputDirect(EFillState sourceState) {
        return ProcessInputInternal(sourceState, OutputPtrs.data());
    }

    EFillState ProcessInputInternal(EFillState sourceState, TUnboxedValue* const* output) {
        if (HasPendingPrefetchBatch()) {
            return ProcessPrefetchBatch();
        }

        if (sourceState == EFillState::Yield) {
            return sourceState;
        } else if (sourceState == EFillState::SourceEmpty) {
            return ProcessInputFinished();
        }

        if (Keyless) {
            ProcessKeylessRow(Ctx.WideFields.data() + WideFieldsIndex);
            return EFillState::ContinueFilling;
        }
        if (BypassActivated) {
            ++InputRows;
            ++OutputRows;
            PassthroughFetchedRow(Ctx.WideFields.data() + WideFieldsIndex, output);
            return EFillState::ImmediateOutput;
        } else {
            return ProcessKeyedRow(Ctx.WideFields.data() + WideFieldsIndex);
        }
    }

    NUdf::EFetchStatus TryDrain(NUdf::TUnboxedValue* const* outputPtrs) override {
        return TryDrainInternal(outputPtrs);
    }

    // Drain from the internal buffer
    NUdf::EFetchStatus TryDrainDirect() {
        return TryDrainInternal(OutputPtrs.data());
    }

    NUdf::EFetchStatus TryDrainInternal(NUdf::TUnboxedValue* const* outputPtrs) {
        void* tuple = DrainArenaIterator.Next();
        if (!tuple) {
            if (CheckRefillFromPendingBuckets()) {
                return NUdf::EFetchStatus::Yield;
            }
            tuple = DrainArenaIterator.Next();
        }

        if (!tuple) {
            if (!IsAggregation) {
                PrepareForNewBatch();
            } else {
                Map.Reset();
                Store->Clear();
            }
            Draining = false;
            return NUdf::EFetchStatus::Finish;
        }

        FinalizeRecord(tuple, outputPtrs);

        OutputRowCounter.Inc();
        OutputRows++;

        return NUdf::EFetchStatus::Ok;
    }

private:
    NYql::NUdf::TCounter OutputRowCounter;
    TInstant StartMoment;
    [[maybe_unused]] size_t OutputWidth;
    TUnboxedValueVector OutputBuffer;
    TVector<TUnboxedValue*> OutputPtrs;

};

class TBlockAggregationState: public TBaseAggregationState
{
private:
    bool OpenBlock() {
        const auto batchLength = TArrowBlock::From(InputBuffer.back()).GetDatum().scalar_as<arrow::UInt64Scalar>().value;
        if (!batchLength) {
            CurrentInputBatchSize = 0;
            CurrentInputBatchPtr = 0;
            return false;
        }

        if (CountRowsOnly) {
            if (!KeylessState) {
                KeylessState = CreateRecord({}, 0, {}) + StatesOffset;
            }
            InputRows += batchLength;
            for (const auto& item : RecordLayout.GetStateLayout().GetItems()) {
                WriteUnaligned<ui64>(KeylessState + item.Offset, InputRows);
            }
            return false;
        }

        CurrentInputBatchSize = batchLength;
        CurrentInputBatchPtr = 0;

        return true;
    }

public:
    TBlockAggregationState(
        TMemoryUsageInfo* memInfo,
        TComputationContext& ctx,
        NYql::NUdf::TLoggerPtr logger,
        NYql::NUdf::TLogComponentId logComponent,
        NYql::NUdf::TCounter& outputRowCounter,
        size_t memoryLimit,
        const std::vector<TType*>& inputTypes,
        const std::vector<TType*>& outputTypes,
        const NDqHashOperatorCommon::TCombinerNodes& nodes,
        ui32 wideFieldsIndex,
        const TKeyTypes& keyTypes,
        const std::vector<TType*>& keyItemTypes,
        const std::vector<TType*>& stateItemTypes,
        const size_t maxOutputBlockLen,
        const bool forLLVM,
        const bool isAggregator,
        const bool enableSpilling,
        const TDqHashCombineTestParams& testParams
    )
        : TBaseAggregationState(
            memInfo, ctx, logger, logComponent, memoryLimit, inputTypes.size() - 1, nodes, wideFieldsIndex,
            keyTypes, keyItemTypes, stateItemTypes, forLLVM, isAggregator, enableSpilling, true, testParams, true
        )
        , OutputRowCounter(outputRowCounter)
        , InputTypes(inputTypes)
        , OutputTypes(outputTypes)
        , InputColumns(inputTypes.size() - 1)
        , OutputColumns(outputTypes.size() - 1)
        , MaxOutputBlockLen(maxOutputBlockLen)
        , CountRowsOnly(Keyless && AllStatesNative && std::all_of(nodes.NativeAggregations.begin(), nodes.NativeAggregations.end(),
            [](const auto& plan) { return plan.Aggregation == NDqHashOperatorCommon::ENativeAggregation::CountRows; }))
    {
        InputBuffer.resize(InputColumns + 1, TUnboxedValuePod());
        std::transform(InputBuffer.begin(), InputBuffer.end(), Ctx.WideFields.data() + WideFieldsIndex, [&](TUnboxedValue& val) {
            return &val;
        });

        OutputBuffer.resize(OutputColumns, TUnboxedValuePod());
        std::transform(OutputBuffer.begin(), OutputBuffer.end(), std::back_inserter(OutputBufferPointers), [&](TUnboxedValue& val) {
            return &val;
        });

        if (RecordLayout.GetKeyLayout().GetStringCount()) {
            NativeOutputKeys.resize(OutputColumns);
            for (size_t i = 0; i < OutputColumns; ++i) {
                const auto key = Nodes.DirectFinishKeys[i];
                if (key && Nodes.NativeStringKeys[*key]) {
                    NativeOutputKeys[i] = key;
                    OutputBufferPointers[i] = nullptr;
                    if (EnableSpilling && std::find(DrainStringKeys.begin(), DrainStringKeys.end(), *key) == DrainStringKeys.end()) {
                        DrainStringKeys.push_back(*key);
                    }
                }
            }
        }

        DrainBuffer.resize(OutputColumns + 1, TUnboxedValuePod());
        std::transform(DrainBuffer.begin(), DrainBuffer.end(), std::back_inserter(DrainBufferPointers), [&](TUnboxedValue& val) {
            return &val;
        });

        const auto& pgBuilder = ctx.Builder->GetPgBuilder();
        TTypeInfoHelper typeInfoHelper;

        if (!CountRowsOnly) {
            RowBuffer.resize(InputColumns, TUnboxedValuePod());
            std::transform(RowBuffer.begin(), RowBuffer.end(), std::back_inserter(RowBufferPointers), [&](TUnboxedValue& val) {
                return &val;
            });

            // TODO: don't really need the i/o converter for the last input/output column
            for (auto type : InputTypes) {
                InputReaders.push_back(MakeBlockReader(typeInfoHelper, type));
                InputItemConverters.push_back(MakeBlockItemConverter(typeInfoHelper, type, pgBuilder));
            }
        }

        for (auto type : OutputTypes) {
            OutputItemConverters.push_back(MakeBlockItemConverter(typeInfoHelper, type, pgBuilder));
        }

        InputUnpackedItemsType = TMultiType::Create(InputTypes.size() - 1, InputTypes.data(), ctx.TypeEnv);

        BlockArrays.resize(OutputColumns);
        BlockDatums.resize(OutputColumns);
        CallTestStateCallback();
    }

    Y_FORCE_INLINE void UnpackRowFromCurrentInputBlock(size_t index, TUnboxedValue* row, TDqHashCombineString* strings = nullptr) {
        for (size_t i = 0; i < InputColumns; ++i) {
            const auto& datum = TArrowBlock::From(InputBuffer[i]).GetDatum();
            NYql::NUdf::TBlockItem blockItem;
            if (datum.is_scalar()) {
                const auto& scalar = datum.scalar();
                MKQL_ENSURE(!!scalar, "Scalar value must not be empty");
                blockItem = InputReaders[i]->GetScalarItem(*scalar);
            } else {
                const auto& array = datum.array();
                MKQL_ENSURE(!!array, "Array value must not be empty");
                blockItem = InputReaders[i]->GetItem(*array, index);
            }
            if (strings && NativeInputKeys[i]) {
                strings[*NativeInputKeys[i]] =
                    blockItem ? TDqHashCombineString::Borrow(blockItem.AsStringRef()) : TDqHashCombineString{};
                row[i] = TUnboxedValuePod{};
            } else {
                row[i] = InputItemConverters[i]->MakeValue(blockItem, Ctx.HolderFactory);
            }
        }
    }

    void UnpackNextRowFromCurrentInputBlock() {
        UnpackRowFromCurrentInputBlock(CurrentInputBatchPtr, RowBuffer.data());
        ++CurrentInputBatchPtr;
    }

    void PrepareNativeStringRow(size_t index, size_t slot) {
        auto* row = PrefetchRows.data() + slot * InputUnpackedWidth;
        auto* strings = PrefetchStringKeys.data() + slot * KeyTypes.size();
        UnpackRowFromCurrentInputBlock(index, row, strings);
        PreparePrefetchKey(slot, row, strings);
    }

    void OutputPendingSlicedBlock(NUdf::TUnboxedValue* const* output) {
        MKQL_ENSURE(HasPendingBlocks, "Expected a pending output block but there is none");
        MKQL_ENSURE(output[OutputColumns], "Block height output must not be null");

        // Slice off the smallest chunk
        size_t sliceSize = BlockSizeRemaining;
        for (ui32 i = 0; i < OutputColumns; ++i) {
            const auto& arr = BlockArrays[i];
            MKQL_ENSURE(!arr.empty() && arr.front()->length <= static_cast<int64_t>(BlockSizeRemaining), "Block column height mismatch at column " << i);
            sliceSize = std::min<ui64>(sliceSize, arr.front()->length);
        }

        for (ui32 i = 0; i < OutputColumns; ++i) {
            auto& arr = BlockArrays[i];
            if (auto& arrayData = arr.front(); ui64(arrayData->length) == sliceSize) {
                if (const auto out = output[i]) {
                    // Pass NYql::EDatumValidationMode::None since we just chop blocks without changing their content.
                    *out = Ctx.HolderFactory.CreateArrowBlock(std::move(arrayData), NYql::EDatumValidationMode::None);
                }
                arr.pop_front();
            }
            else {
                auto slice = NYql::NUdf::Chop(arr.front(), sliceSize);
                if (const auto out = output[i]) {
                    // Pass NYql::EDatumValidationMode::None since we just chop blocks without changing their content.
                    *out = Ctx.HolderFactory.CreateArrowBlock(std::move(slice), NYql::EDatumValidationMode::None);
                }
            }
        }

        *output[OutputColumns] = Ctx.HolderFactory.CreateArrowBlock(arrow::Datum(static_cast<uint64_t>(sliceSize)), Ctx.RuntimeSettings.DatumValidation.Get());

        OutputRowCounter.Add(sliceSize);
        OutputRows += sliceSize;
        BlockSizeRemaining -= sliceSize;

        if (!BlockSizeRemaining) {
            HasPendingBlocks = false;
            for (ui32 i = 0; i < OutputColumns; ++i) {
                BlockDatums[i] = arrow::Datum();
                MKQL_ENSURE(BlockArrays[i].empty(), "Not all columns have been drained completely");
            }
        }
    }

    void CreateBlockBuilders(TTypeInfoHelper& helper, std::vector<std::unique_ptr<NYql::NUdf::IArrayBuilder>>& blockBuilders) {
        blockBuilders.clear();
        blockBuilders.reserve(OutputTypes.size());
        for (size_t i = 0; i < OutputTypes.size(); ++i) {
            blockBuilders.push_back(MakeArrayBuilder(helper, OutputTypes[i], Ctx.ArrowMemoryPool, MaxOutputBlockLen, &Ctx.Builder->GetPgBuilder()));
        }
    }

    void PackLargeOutputBlock(const size_t currentBlockSize, std::vector<std::unique_ptr<NYql::NUdf::IArrayBuilder>>& blockBuilders) {
        // Generate and store "large" (potentially larger than MaxBlockSizeInBytes = 240_KB) block to be sliced later during actual output
        BlockSizeRemaining = currentBlockSize;
        HasPendingBlocks = true;
        for (size_t i = 0; i < OutputColumns; ++i) {
            auto& datum = BlockDatums[i];
            auto& blockColumn = BlockArrays[i];
            datum = blockBuilders[i]->Build(true);

            MKQL_ENSURE(datum.is_arraylike(), "Unexpected block type (expecting array or chunked array)");
            NYql::NUdf::ForEachArrayData(datum, [&blockColumn](const auto& arrayData) {
                blockColumn.push_back(arrayData);
            });
        }
    }

    TUnboxedValue* const* GetInputBuffer() override {
        if (CurrentInputBatchPtr < CurrentInputBatchSize || HasPendingBlocks || HasPendingPrefetchBatch()) {
            return nullptr;
        }
        return Ctx.WideFields.data() + WideFieldsIndex;
    }

    TUnboxedValueVector& GetDenseInputBuffer() override {
        if (CurrentInputBatchPtr < CurrentInputBatchSize || HasPendingBlocks || HasPendingPrefetchBatch()) {
            return EmptyUVs;
        }
        return InputBuffer;
    }

    TUnboxedValue* GetDenseInputBufferDirect() {
        if (CurrentInputBatchPtr < CurrentInputBatchSize || HasPendingBlocks || HasPendingPrefetchBatch()) {
            return nullptr;
        }
        return InputBuffer.data();
    }

    TUnboxedValue* GetDenseOutputBufferDirect() {
        return DrainBuffer.data();
    }

    EFillState ProcessInput(EFillState fetchResult, TUnboxedValue* const* output) override {
        return ProcessInputInternal(fetchResult, output);
    }

    EFillState ProcessInputDirect(EFillState fetchResult) {
        return ProcessInputInternal(fetchResult, DrainBufferPointers.data());
    }

    EFillState ProcessInputInternal(EFillState fetchResult, TUnboxedValue* const* output) {
        if (fetchResult != EFillState::SourceSkipped) {
            MKQL_ENSURE(!HasPendingBlocks, "Cannot read input while there are pending output blocks");

            if (fetchResult == EFillState::Yield) {
                return fetchResult;
            } else if (fetchResult == EFillState::SourceEmpty) {
                return ProcessInputFinished();
            }

            if (!OpenBlock()) {
                return EFillState::ContinueFilling;
            }
        } else if (HasPendingBlocks) {
            // GetDenseInputBuffer/GetDenseInputBufferDirect must return nullptr when HasPendingBlocks is true
            OutputPendingSlicedBlock(output);
            return EFillState::ImmediateOutput;
        }

        if (HasPendingPrefetchBatch()) {
            return ProcessPrefetchBatch();
        }

        if (!BypassActivated) {
            MKQL_ENSURE(!Draining && !SourceEmpty, "Can't fill while draining or when the source is exhausted");

            if (Keyless) {
                while (CurrentInputBatchPtr < CurrentInputBatchSize) {
                    UnpackNextRowFromCurrentInputBlock();
                    ProcessKeylessRow(RowBufferPointers.data());
                }
                return EFillState::ContinueFilling;
            }
            if (!PrefetchStringKeys.empty() && CanPrefetch()) {
                return ProcessNativeStringBlock();
            }
            while (CurrentInputBatchPtr < CurrentInputBatchSize) {
                UnpackNextRowFromCurrentInputBlock();
                const EFillState result = ProcessKeyedRow(RowBufferPointers.data());
                if (result != EFillState::ContinueFilling) {
                    return result;
                }
            }
            return EFillState::ContinueFilling;
        } else {
            ProcessBypassedBlock(output);
            return EFillState::ImmediateOutput;
        }
    }

    static constexpr size_t PrefetchGap = 2;
    static constexpr size_t MinGroupsForRecordPrefetch = 4096;

    EFillState ProcessPipelinedStringBlock() {
        constexpr size_t slots = DqAggregationPrefetchBatchSize;
        constexpr size_t gap = PrefetchGap;
        static_assert(3 * gap < slots);
        std::array<char*, slots> candidates;
        const auto& layout = RecordLayout.GetKeyLayout();
        const auto firstString = layout.GetItems()[layout.GetUnboxedCount()].LogicalIndex;
        const size_t start = CurrentInputBatchPtr;
        const size_t count = CurrentInputBatchSize - start;

        for (size_t t = 0; t < count + 3 * gap; ++t) {
            if (t < count) {
                const size_t slot = t % slots;
                PrepareNativeStringRow(start + t, slot);
                Map->Prefetch(GlobalHashToRhItemHash(PrefetchHashes[slot]));
            }
            if (t >= gap && t - gap < count) {
                const size_t slot = (t - gap) % slots;
                const auto hash = GlobalHashToRhItemHash(PrefetchHashes[slot]);
                candidates[slot] = Map->ProbeHash(hash).value_or(nullptr);
                if (auto* record = candidates[slot]) {
                    NYql::PrefetchForRead(record);
                }
            }
            if (t >= 2 * gap && t - 2 * gap < count) {
                if (auto* record = candidates[(t - 2 * gap) % slots]) {
                    const auto& string = layout.GetString(record, firstString);
                    if (string.IsExternal()) {
                        NYql::PrefetchForRead(string.AsStringRef().Data());
                    }
                }
            }
            if (t >= 3 * gap) {
                const size_t slot = (t - 3 * gap) % slots;
                ++InputRows;
                const auto result = ProcessPrefetchedRow(slot, candidates[slot]);
                ++CurrentInputBatchPtr;
                if (result != EFillState::ContinueFilling || !SpillingStack.empty()) {
                    // Spill can invalidate the arena synchronously. Resume at the first uncommitted Arrow row
                    std::fill(PrefetchRows.begin(), PrefetchRows.end(), TUnboxedValue());
                    return result;
                }
            }
        }
        return EFillState::ContinueFilling;
    }

    EFillState ProcessNativeStringBlock() {
        // Borrowed keys must be consumed before the input block is released
        if (Map->GetSize() >= MinGroupsForRecordPrefetch && CurrentInputBatchSize - CurrentInputBatchPtr > 3 * PrefetchGap) {
            return ProcessPipelinedStringBlock();
        }
        while (CurrentInputBatchPtr < CurrentInputBatchSize) {
            do {
                PrepareNativeStringRow(CurrentInputBatchPtr, PrefetchCount);
                ++CurrentInputBatchPtr;
                ++InputRows;
                ++PrefetchCount;
            } while (PrefetchCount < DqAggregationPrefetchBatchSize && CurrentInputBatchPtr < CurrentInputBatchSize);

            const auto result = ProcessPrefetchBatch();
            if (result != EFillState::ContinueFilling || !SpillingStack.empty()) {
                return result;
            }
        }
        return EFillState::ContinueFilling;
    }

    void ProcessBypassedBlock(TUnboxedValue* const* output)
    {
        // The input block (assumed non-empty) is locked into instance variables and can be iterated over with UnpackNextRowFromCurrentInputBlock();
        // The output is also a block, so we return EFillState::ImmediateOutput (one or more sliced blocks to return; the first one is returned here, others from ProcessInputInternal)
        // LLVM block support is scheduled for removal so all this logic will be simplified soon(tm)

        TTypeInfoHelper helper;
        std::vector<std::unique_ptr<NYql::NUdf::IArrayBuilder>> blockBuilders;

        CreateBlockBuilders(helper, blockBuilders);

        MKQL_ENSURE(CurrentInputBatchPtr < CurrentInputBatchSize, "Can't ProcessBypassedBlock when the input block has no rows left");

        size_t currentBlockSize = 0;

        while (CurrentInputBatchPtr < CurrentInputBatchSize && currentBlockSize < MaxOutputBlockLen) {
            ++InputRows;
            UnpackNextRowFromCurrentInputBlock();
            PassthroughFetchedRow(RowBufferPointers.data(), OutputBufferPointers.data());
            for (size_t i = 0; i < OutputColumns; ++i) {
                auto blockItem = OutputItemConverters[i]->MakeItem(OutputBuffer[i]);
                blockBuilders[i]->Add(blockItem);
                OutputBuffer[i] = TUnboxedValuePod();
            }
            ++currentBlockSize;
        }

        PackLargeOutputBlock(currentBlockSize, blockBuilders);
        OutputPendingSlicedBlock(output);
    }

    NUdf::EFetchStatus TryDrain(NUdf::TUnboxedValue* const* output) override {
        return TryDrainBlocks(output);
    }

    NUdf::EFetchStatus TryDrainDirect() {
        return TryDrainBlocks(DrainBufferPointers.data());
    }

    NUdf::EFetchStatus TryDrainBlocks(NUdf::TUnboxedValue* const* output) {
        if (!HasPendingBlocks) {
            // Try and generate some output blocks if there are none pending yet
            auto status = RecordLayout.GetKeyLayout().GetStringCount()
                ? TryDrainInternal<true>() : TryDrainInternal<false>();
            if (status != NUdf::EFetchStatus::Ok) {
                return status;
            }
        }

        OutputPendingSlicedBlock(output);
        return NUdf::EFetchStatus::Ok;
    }

    Y_FORCE_INLINE void PrefetchDrainStrings() const {
        constexpr ui32 distance = 4;
        // Next() already advanced the iterator past the record being finalized
        if (const auto* record = DrainArenaIterator.PeekInPage(distance - 1)) {
            for (const auto key : DrainStringKeys) {
                const auto& string = RecordLayout.GetKeyLayout().GetString(record, key);
                if (string.IsExternal()) {
                    const auto view = string.AsStringRef();
                    NYql::PrefetchForRead(view.Data());
                    NYql::PrefetchForRead(view.Data() + (view.Size() - 1));
                }
            }
        }
    }

    template <bool NativeStrings>
    NUdf::EFetchStatus TryDrainInternal() {
        MKQL_ENSURE(IsDraining(), "Cannot call TryDrain() unless IsDraining()");

        TTypeInfoHelper helper;
        std::vector<std::unique_ptr<NYql::NUdf::IArrayBuilder>> blockBuilders;

        CreateBlockBuilders(helper, blockBuilders);

        size_t currentBlockSize = 0;
        void* tuple = nullptr;

        // Spill replay uses a single tag, so consecutive records usually have nearby strings
        const bool prefetchStrings = NativeStrings && !DrainStringKeys.empty() && SpillingStack.empty();
        while (currentBlockSize < MaxOutputBlockLen) {
            tuple = DrainArenaIterator.Next();
            if (!tuple && !currentBlockSize) {
                if (CheckRefillFromPendingBuckets()) {
                    return NUdf::EFetchStatus::Yield;
                }
                tuple = DrainArenaIterator.Next();
            }

            if (!tuple) {
                break;
            }

            if (prefetchStrings) {
                PrefetchDrainStrings();
            }

            try {
                FinalizeRecord(tuple, OutputBufferPointers.data(), false);
            } catch (...) {
                RecordLayout.Destroy(tuple);
                throw;
            }

            // FinalizeRecord moves out all owned values except native string keys
            Y_DEFER {
                if constexpr (NativeStrings) {
                    RecordLayout.GetKeyLayout().Destroy(tuple);
                }
            };
            for (size_t i = 0; i < OutputColumns; ++i) {
                if constexpr (NativeStrings) {
                    if (const auto key = NativeOutputKeys[i]) {
                        blockBuilders[i]->Add(MakeStringBlockItem(RecordLayout.GetKeyLayout().GetString(tuple, *key)));
                        continue;
                    }
                }
                blockBuilders[i]->Add(OutputItemConverters[i]->MakeItem(OutputBuffer[i]));
                OutputBuffer[i] = TUnboxedValuePod();
            }

            ++currentBlockSize;
        }

        if (currentBlockSize) {
            PackLargeOutputBlock(currentBlockSize, blockBuilders);
            return NUdf::EFetchStatus::Ok;
        }

        MKQL_ENSURE(!tuple, "Empty block has been generated while the state is still draining");

        Draining = false;
        if (!IsAggregation) {
            PrepareForNewBatch();
        } else {
            Map.Reset();
            Store->Clear();
        }

        return NUdf::EFetchStatus::Finish;
    }

private:
    static NUdf::TBlockItem MakeStringBlockItem(const TDqHashCombineString& string) {
        return string.HasValue() ? NUdf::TBlockItem(string.AsStringRef()) : NUdf::TBlockItem{};
    }

    NYql::NUdf::TCounter OutputRowCounter;

    std::vector<TType*> InputTypes;
    std::vector<TType*> OutputTypes;

    size_t InputColumns; // without the block height column
    size_t OutputColumns;

    const size_t MaxOutputBlockLen;
    const bool CountRowsOnly;

    std::vector<std::unique_ptr<IBlockReader>> InputReaders;
    std::vector<std::unique_ptr<IBlockItemConverter>> InputItemConverters;

    std::vector<std::unique_ptr<IBlockItemConverter>> OutputItemConverters;

    TUnboxedValueVector RowBuffer;
    std::vector<std::optional<ui32>> NativeOutputKeys;
    std::vector<ui32> DrainStringKeys;
    std::vector<TUnboxedValue*> RowBufferPointers;

    TUnboxedValueVector OutputBuffer;
    std::vector<TUnboxedValue*> OutputBufferPointers;

    TUnboxedValueVector DrainBuffer;
    std::vector<TUnboxedValue*> DrainBufferPointers;

    std::vector<arrow::Datum> BlockDatums;
    std::vector<std::deque<std::shared_ptr<arrow::ArrayData>>> BlockArrays;
    bool HasPendingBlocks = false;
    size_t BlockSizeRemaining = 0;

    size_t CurrentInputBatchSize = 0;
    size_t CurrentInputBatchPtr = 0;
};

class TDqHashCombine;

class TCombinerOutputStreamValue : public TComputationValue<TCombinerOutputStreamValue> {
public:
    using TBase = TComputationValue<TCombinerOutputStreamValue>;

    TCombinerOutputStreamValue(TMemoryUsageInfo* memInfo, TUnboxedValue boxedState, TUnboxedValue inputStream)
        : TBase(memInfo)
        , BoxedState(boxedState)
        , InputStream(inputStream)
        , UnboxedState(*static_cast<TBaseAggregationState*>(BoxedState.AsBoxed().Get()))
    {
    }

    NUdf::EFetchStatus WideFetch(NUdf::TUnboxedValue* output, ui32 width) override {
        auto& state = UnboxedState;

        if (state.RunCurrentAsyncTask()) {
            return NUdf::EFetchStatus::Yield;
        }

        if (width && (width != OutputPtrs.size() || output != OutputPtrs.front())) {
            OutputPtrs.resize(width, nullptr);
            std::transform(output, output + width, OutputPtrs.begin(), [&](TUnboxedValue& val) {
                return &val;
            });
        }

        for (;;) {
            if (!state.IsDraining()) {
                if (state.IsSourceEmpty()) {
                    break;
                }

                EFillState sourceState;
                if (TUnboxedValueVector& buf = state.GetDenseInputBuffer(); buf.size()) {
                    sourceState = FetchFromStream(InputStream, buf);
                } else {
                    sourceState = EFillState::SourceSkipped;
                }

                auto fillResult = state.ProcessInput(sourceState, OutputPtrs.data());
                if (fillResult == EFillState::Yield) {
                    return NUdf::EFetchStatus::Yield;
                } else if (fillResult == EFillState::ContinueFilling) {
                    continue;
                } else if (fillResult == EFillState::ImmediateOutput) {
                    return NUdf::EFetchStatus::Ok;
                } else {
                    MKQL_ENSURE(state.IsDraining(), "Expected state to be switched to draining");
                }
            }

            auto drainResult = state.TryDrain(OutputPtrs.data());
            if (drainResult == NUdf::EFetchStatus::Yield || drainResult == NUdf::EFetchStatus::Ok) {
                return drainResult;
            } else if (drainResult == NUdf::EFetchStatus::Finish && state.IsSourceEmpty()) {
                break;
            } else {
                // Loop back to reading inputs
            }
        }

        return NUdf::EFetchStatus::Finish;
    }

private:
    TUnboxedValue BoxedState;
    TUnboxedValue InputStream;
    TBaseAggregationState& UnboxedState;
    std::vector<TUnboxedValue*> OutputPtrs;
};

class TDqHashCombineFlowWrapper: public TStatefulWideFlowCodegeneratorNode<TDqHashCombineFlowWrapper>, public TDqHashCombineTestPoints
{
public:
    using TBaseComputation = TStatefulWideFlowCodegeneratorNode<TDqHashCombineFlowWrapper>;

    TDqHashCombineFlowWrapper(
        TComputationMutables& mutables, IComputationWideFlowNode* source,
        const bool blockMode,
        const std::vector<TType*>& inputTypes, const std::vector<TType*>& outputTypes,
        size_t inputWidth, const std::vector<TType*>& keyItemTypes, const std::vector<TType*>& stateItemTypes,
        NDqHashOperatorCommon::TCombinerNodes&& nodes, TKeyTypes&& keyTypes, ui64 memoryLimit, size_t maxOutputBlockLen,
        const bool isAggregator, const bool enableSpilling
    )
        : TBaseComputation(mutables, source, EValueRepresentation::Boxed)
        , BlockMode(blockMode)
        , Source(source)
        , InputTypes(inputTypes)
        , OutputTypes(outputTypes)
        , KeyItemTypes(keyItemTypes)
        , StateItemTypes(stateItemTypes)
        , InputWidth(inputWidth)
        , Nodes(std::move(nodes))
        , KeyTypes(std::move(keyTypes))
        , MemoryLimit(memoryLimit)
        , MaxOutputBlockLen(maxOutputBlockLen)
        , WideFieldsIndex(mutables.IncrementWideFieldsIndex(InputWidth)) // Need to reserve this here, can't do it later after the Context is built
        , IsAggregator(isAggregator)
        , EnableSpilling(enableSpilling)
    {
    }

    static Y_FORCE_INLINE EFillState FetchResultToFillState(EFetchResult fetchResult)
    {
        switch (fetchResult) {
            case EFetchResult::Finish:
                return EFillState::SourceEmpty;
            case EFetchResult::One:
                return EFillState::ContinueFilling;
            case EFetchResult::Yield:
                return EFillState::Yield;
            default:
                MKQL_ENSURE(false, "Unexpected fetch result value: " << static_cast<int>(fetchResult));
                __builtin_unreachable();
        }
    }

    EFetchResult DoCalculate(NUdf::TUnboxedValue& boxedState, TComputationContext& ctx, NUdf::TUnboxedValue*const* output) const {
        if (boxedState.IsInvalid()) {
            MakeState(ctx, boxedState);
        }

        TBaseAggregationState& state = *static_cast<TBaseAggregationState*>(boxedState.AsBoxed().Get());

        if (state.RunCurrentAsyncTask()) {
            return EFetchResult::Yield;
        }

        for (;;) {
            if (!state.IsDraining()) {
                if (state.IsSourceEmpty()) {
                    break;
                }

                EFillState fillState;
                if (TUnboxedValue* const* buf = state.GetInputBuffer()) {
                    fillState = FetchResultToFillState(Source->FetchValues(ctx, buf));
                } else {
                    fillState = EFillState::SourceSkipped;
                }

                auto processResult = state.ProcessInput(fillState, output);

                if (processResult == EFillState::Yield) {
                    return EFetchResult::Yield;
                } else if (processResult == EFillState::ContinueFilling) {
                    continue;
                } else if (processResult == EFillState::ImmediateOutput) {
                    return EFetchResult::One;
                } else {
                    MKQL_ENSURE(state.IsDraining(), "Expected state to be switched to draining");
                }
            }

            auto drainResult = state.TryDrain(output);
            if (drainResult == NUdf::EFetchStatus::Yield) {
                return EFetchResult::Yield;
            } else if (drainResult == NUdf::EFetchStatus::Ok) {
                return EFetchResult::One;
            } else if (state.IsSourceEmpty()) {
                break;
            }
        }

        return EFetchResult::Finish;
    }

    void RegisterDependencies() const final
    {
        if (auto flow = FlowDependsOn(Source)) {
            Nodes.RegisterDependencies(
                [this, flow](IComputationNode* node){ this->DependsOn(flow, node); },
                [this, flow](IComputationExternalNode* node){ this->Own(flow, node); }
            );
        }
    }

    virtual void DisableKeyPassthrough(const bool disable) override {
        TestParams.DisableKeyPassthrough = disable;
    }

    virtual void SetTestStateCallback(const TTestStateCallback& callback) override {
        TestParams.StateCallback = callback;
    }

    void SetStateSnapshotOnDestroy(const TTestStateSnapshotCallback& callback) override {
        TestParams.StateSnapshotOnDestroy = callback;
    }

#if !defined(MKQL_DISABLE_CODEGEN)
    TGenerateResult DoGenGetValues(
        const TCodegenContext& ctx, Value* statePtr, BasicBlock*& block) const override
    {
        auto& context = ctx.Codegen.GetContext();

        const auto valueType = Type::getInt128Ty(context); // TUnboxedValue represented as int128
        const auto ptrValueType = PointerType::getUnqual(valueType); // int128* (pointer to an UV)
        const auto statusType = Type::getInt32Ty(context); // for enum values
        const auto sizeType = Type::getInt64Ty(context);

        const auto ptrType = PointerType::getUnqual(StructType::get(context)); // generic pointer

        // this compute node
        const auto self = CastInst::Create(Instruction::IntToPtr, ConstantInt::get(Type::getInt64Ty(context), uintptr_t(this)), ptrType, "self", block);

        [[maybe_unused]] const auto outputWidth = ConstantInt::get(sizeType, OutputTypes.size());

        // generated program (LLVM function) start
        const auto atFuncTop = &ctx.Func->getEntryBlock().back();

        // our node's GetNodeValues generated code starts here
        const auto dqHashGetValues = BasicBlock::Create(context, "dq_hash_get_values", ctx.Func);
        BranchInst::Create(dqHashGetValues, block);
        block = dqHashGetValues;

        const auto makeState = BasicBlock::Create(context, "dq_hash_make", ctx.Func);
        const auto main = BasicBlock::Create(context, "dq_hash_main", ctx.Func);

        // Check if the boxed state has been created and call MakeState if necessary
        BranchInst::Create(makeState, main, IsInvalid(statePtr, block, context), block);
        block = makeState;

        const auto makeFunc = ConstantInt::get(Type::getInt64Ty(context), GetMethodPtr<&TDqHashCombineFlowWrapper::MakeStateForLLVM>());
        const auto makeFuncType = FunctionType::get(Type::getVoidTy(context), {self->getType(), ctx.Ctx->getType(), statePtr->getType()}, false);
        const auto makeFuncPtr = CastInst::Create(Instruction::IntToPtr, makeFunc, PointerType::getUnqual(makeFuncType), "function", block);
        CallInst::Create(makeFuncType, makeFuncPtr, {self, ctx.Ctx, statePtr}, "", block);

        BranchInst::Create(main, block);
        block = main;

        const auto checkAsyncTask = BasicBlock::Create(context, "dq_hash_check_async_task", ctx.Func);
        const auto inputLoop = BasicBlock::Create(context, "dq_hash_input_loop", ctx.Func);
        const auto tryDrain = BasicBlock::Create(context, "dq_hash_try_drain_call", ctx.Func);
        const auto tryCheckEmptyInput = BasicBlock::Create(context, "dq_hash_check_empty_input", ctx.Func);
        const auto tryFetch = BasicBlock::Create(context, "dq_hash_try_fetch", ctx.Func);
        const auto returnFinish = BasicBlock::Create(context, "dq_hash_return_finish", ctx.Func);
        const auto returnYield = BasicBlock::Create(context, "dq_hash_return_yield", ctx.Func);
        const auto returnOne = BasicBlock::Create(context, "dq_hash_return_one", ctx.Func);

        // Extract the pointer to the boxed state so we can call non-virtual methods on it
        const auto boxedStatePtrType = PointerType::getUnqual(StructType::get(context));
        const auto stateUV = new LoadInst(valueType, statePtr, "dq_hash_load_state", block);
        const auto boxedStateHalf = CastInst::Create(Instruction::Trunc, stateUV, Type::getInt64Ty(context), "dq_hash_extract_state_ptr", block);
        const auto boxedStatePtr = CastInst::Create(Instruction::IntToPtr, boxedStateHalf, boxedStatePtrType, "self", block);

        // State method declarations depend on the boxed state pointer type
        const auto boolStateMethodType = FunctionType::get(Type::getInt1Ty(context), {boxedStatePtr->getType()}, false);
        const auto uvPtrStateMethodType = FunctionType::get(ptrValueType, {boxedStatePtr->getType()}, false);
        const auto enumStateMethodType = FunctionType::get(statusType, {boxedStatePtr->getType()}, false);
        const auto statusToStatusMethodType = FunctionType::get(statusType, {boxedStatePtr->getType(), statusType}, false);

        // Non-virtual state methods
        auto isDrainingMethodAddr = ConstantInt::get(Type::getInt64Ty(context), GetMethodPtr<&TBaseAggregationState::IsDraining>());
        auto isSourceEmptyMethodAddr = ConstantInt::get(Type::getInt64Ty(context), GetMethodPtr<&TBaseAggregationState::IsSourceEmpty>());
        auto getInputBufferMethodAddr = ConstantInt::get(Type::getInt64Ty(context),
            BlockMode ? GetMethodPtr<&TBlockAggregationState::GetDenseInputBufferDirect>() : GetMethodPtr<&TWideAggregationState::GetDenseInputBufferDirect>());
        auto getOutputBufferMethodAddr = ConstantInt::get(Type::getInt64Ty(context),
            BlockMode ? GetMethodPtr<&TBlockAggregationState::GetDenseOutputBufferDirect>() : GetMethodPtr<&TWideAggregationState::GetDenseOutputBufferDirect>());
        auto processInputMethodAddr = ConstantInt::get(Type::getInt64Ty(context),
            BlockMode ? GetMethodPtr<&TBlockAggregationState::ProcessInputDirect>() : GetMethodPtr<&TWideAggregationState::ProcessInputDirect>());
        const auto drainMethodAddr = ConstantInt::get(Type::getInt64Ty(context),
            BlockMode ? GetMethodPtr<&TBlockAggregationState::TryDrainDirect>() : GetMethodPtr<&TWideAggregationState::TryDrainDirect>());
        const auto runCurrentAsyncTaskMethodAddr = ConstantInt::get(Type::getInt64Ty(context), GetMethodPtr<&TBaseAggregationState::RunCurrentAsyncTask>());

        const auto isDrainingMethodPtr = CastInst::Create(Instruction::IntToPtr, isDrainingMethodAddr, PointerType::getUnqual(boolStateMethodType), "dq_hash_is_draining", atFuncTop);
        const auto isSourceEmptyMethodPtr = CastInst::Create(Instruction::IntToPtr, isSourceEmptyMethodAddr, PointerType::getUnqual(boolStateMethodType), "dq_hash_is_source_empty", atFuncTop);
        const auto getInputBufferMethodPtr = CastInst::Create(Instruction::IntToPtr, getInputBufferMethodAddr, PointerType::getUnqual(uvPtrStateMethodType), "dq_hash_get_input_buffer", atFuncTop);
        const auto getOutputBufferMethodPtr = CastInst::Create(Instruction::IntToPtr, getOutputBufferMethodAddr, PointerType::getUnqual(uvPtrStateMethodType), "dq_hash_get_output_buffer", atFuncTop);
        const auto processInputMethodPtr = CastInst::Create(Instruction::IntToPtr, processInputMethodAddr, PointerType::getUnqual(statusToStatusMethodType), "dq_hash_process_input_fn", atFuncTop);
        const auto drainMethodPtr = CastInst::Create(Instruction::IntToPtr, drainMethodAddr, PointerType::getUnqual(enumStateMethodType), "dq_hash_try_drain_fn", atFuncTop);
        const auto runCurrentAsyncTaskMethodPtr = CastInst::Create(Instruction::IntToPtr, runCurrentAsyncTaskMethodAddr, PointerType::getUnqual(boolStateMethodType), "dq_run_current_async_task", atFuncTop);

        // Allocate and init a pointer to the output buffer on the stack (initialize to nullptr until after the row is processed)
        const auto outputBufPtr = new AllocaInst(ptrValueType, 0U, "dq_hash_output_buf_ptr", atFuncTop);
        new StoreInst(
            CastInst::Create(Instruction::IntToPtr, ConstantInt::get(Type::getInt64Ty(context), 0), ptrValueType, "", atFuncTop),
        outputBufPtr, atFuncTop);

        // Re-implementation of C++ DoCalculate starts here
        BranchInst::Create(checkAsyncTask, block);

        block = checkAsyncTask;
        auto callRunTask = CallInst::Create(boolStateMethodType, runCurrentAsyncTaskMethodPtr, {boxedStatePtr}, "dq_hash_call_run_current_async_task", block);
        BranchInst::Create(returnYield, inputLoop, callRunTask, block);

        block = inputLoop;
        auto callIsDraining = CallInst::Create(boolStateMethodType, isDrainingMethodPtr, {boxedStatePtr}, "dq_hash_call_is_draining", block);
        BranchInst::Create(tryDrain, tryCheckEmptyInput, callIsDraining, block);

        block = tryCheckEmptyInput;
        auto callIsEmpty = CallInst::Create(boolStateMethodType, isSourceEmptyMethodPtr, {boxedStatePtr}, "dq_hash_call_is_empty", block);
        BranchInst::Create(returnFinish, tryFetch, callIsEmpty, block);

        block = tryFetch;
        auto inBuf = CallInst::Create(uvPtrStateMethodType, getInputBufferMethodPtr, {boxedStatePtr}, "dq_hash_call_get_input_buffer", block);
        auto isBufNull = CmpInst::Create(Instruction::ICmp, ICmpInst::ICMP_EQ, inBuf, ConstantPointerNull::get(ptrValueType), "", block);

        const auto blockInputEnd = BasicBlock::Create(context, "dq_hash_input_end", ctx.Func);
        const auto blockBufNull = BasicBlock::Create(context, "", ctx.Func);
        const auto blockBufNotNull = BasicBlock::Create(context, "", ctx.Func);
        BranchInst::Create(blockBufNull, blockBufNotNull, isBufNull, block);

        const auto blockInputOk = BasicBlock::Create(context, "", ctx.Func);
        const auto blockInputYield = BasicBlock::Create(context, "", ctx.Func);
        const auto blockInputFinish = BasicBlock::Create(context, "", ctx.Func);
        // Join block to ensure a single predecessor for the 'OK' path
        const auto blockInputOkJoin = BasicBlock::Create(context, "dq_hash_input_ok_join", ctx.Func);

        block = blockBufNull;
        auto fillStateNull = ConstantInt::get(statusType, static_cast<i32>(EFillState::SourceSkipped));
        BranchInst::Create(blockInputEnd, block);

        block = blockBufNotNull;

        const auto getres = GetNodeValues(Source, ctx, block);
        const auto choice = SwitchInst::Create(getres.first, blockInputOk, 2U, block);
        choice->addCase(ConstantInt::get(statusType, static_cast<i32>(EFetchResult::Yield)), blockInputYield);
        choice->addCase(ConstantInt::get(statusType, static_cast<i32>(EFetchResult::Finish)), blockInputFinish);

        block = blockInputOk;
        for (size_t i = 0; i < InputTypes.size(); ++i) {
            auto val = getres.second[i](ctx, block);
            const auto storePtr = GetElementPtrInst::CreateInBounds(valueType, inBuf, {
                ConstantInt::get(Type::getInt32Ty(ctx.Codegen.GetContext()), i)
            }, "dq_hash_input_load", block);
            new StoreInst(val, storePtr, block);
        }
        auto fillStateOk = ConstantInt::get(statusType, static_cast<i32>(EFillState::ContinueFilling));
        // Route through join block to keep PHI predecessors stable
        BranchInst::Create(blockInputOkJoin, block);

        block = blockInputYield;
        auto fillStateYield = ConstantInt::get(statusType, static_cast<i32>(EFillState::Yield));
        BranchInst::Create(blockInputEnd, block);

        block = blockInputFinish;
        auto fillStateFinish = ConstantInt::get(statusType, static_cast<i32>(EFillState::SourceEmpty));
        BranchInst::Create(blockInputEnd, block);

        // Ensure the OK-path join block unconditionally reaches input_end
        block = blockInputOkJoin;
        BranchInst::Create(blockInputEnd, block);

        block = blockInputEnd;
        const auto fillState = PHINode::Create(statusType, 4U, "dq_hash_input_state", block);
        fillState->addIncoming(fillStateNull, blockBufNull);
        fillState->addIncoming(fillStateOk, blockInputOkJoin);
        fillState->addIncoming(fillStateYield, blockInputYield);
        fillState->addIncoming(fillStateFinish, blockInputFinish);

        auto processInputResult = CallInst::Create(statusToStatusMethodType, processInputMethodPtr, {boxedStatePtr, fillState}, "dq_hash_call_process_input", block);
        const auto handleProcessResult = SwitchInst::Create(processInputResult, tryDrain, 3U, block);
        handleProcessResult->addCase(ConstantInt::get(statusType, static_cast<i32>(EFillState::Yield)), returnYield);
        handleProcessResult->addCase(ConstantInt::get(statusType, static_cast<i32>(EFillState::ContinueFilling)), inputLoop);
        // ImmediateOutput: ProcessInputDirect has already written a row/block into the buffer
        // returned by GetDenseOutputBufferDirect, so just return EFetchResult::One
        handleProcessResult->addCase(ConstantInt::get(statusType, static_cast<i32>(EFillState::ImmediateOutput)), returnOne);

        block = tryDrain;

        const auto blockCheckSourceEmpty = BasicBlock::Create(context, "dq_hash_drain_check_empty", ctx.Func);

        auto tryDrainResult = CallInst::Create(enumStateMethodType, drainMethodPtr, {boxedStatePtr}, "dq_hash_drain_result", block);
        const auto handleDrainResult = SwitchInst::Create(tryDrainResult, blockCheckSourceEmpty, 2U, block);
        handleDrainResult->addCase(ConstantInt::get(statusType, static_cast<i32>(NUdf::EFetchStatus::Yield)), returnYield);
        handleDrainResult->addCase(ConstantInt::get(statusType, static_cast<i32>(NUdf::EFetchStatus::Ok)), returnOne);

        block = blockCheckSourceEmpty;
        auto callIsEmptyOnDrainResult = CallInst::Create(boolStateMethodType, isSourceEmptyMethodPtr, {boxedStatePtr}, "dq_hash_call_is_empty_on_drain", block);
        BranchInst::Create(returnFinish, inputLoop, callIsEmptyOnDrainResult, block);

        const auto ret = BasicBlock::Create(context, "dq_hash_return", ctx.Func);

        block = returnFinish;
        auto retValueFinish = ConstantInt::get(statusType, static_cast<i32>(EFetchResult::Finish));
        BranchInst::Create(ret, block);

        block = returnYield;
        auto retValueYield = ConstantInt::get(statusType, static_cast<i32>(EFetchResult::Yield));
        BranchInst::Create(ret, block);

        block = returnOne;
        auto retValueOne = ConstantInt::get(statusType, static_cast<i32>(EFetchResult::One));
        BranchInst::Create(ret, block);

        block = ret;
        const auto retValue = PHINode::Create(statusType, 2U, "dq_hash_ret_value", block);
        retValue->addIncoming(retValueFinish, returnFinish);
        retValue->addIncoming(retValueYield, returnYield);
        retValue->addIncoming(retValueOne, returnOne);

        // Get the output buffer allocated inside the state
        new StoreInst(
            CallInst::Create(uvPtrStateMethodType, getOutputBufferMethodPtr, {boxedStatePtr}, "dq_hash_call_get_output_buffer", block),
            outputBufPtr, block);

        TGenerateResult genResult;
        genResult.first = retValue;

        const size_t outputColumns = OutputTypes.size();
        for (size_t i = 0; i < outputColumns; ++i) {
                genResult.second.push_back([i, outputBufPtr, ptrValueType, valueType](const TCodegenContext& ctx, BasicBlock*& subblock) -> Value* {
                    auto outputPtrVal = new LoadInst(ptrValueType, outputBufPtr, "", subblock);
                    const auto loadPtr = GetElementPtrInst::CreateInBounds(valueType, outputPtrVal, {
                        ConstantInt::get(Type::getInt32Ty(ctx.Codegen.GetContext()), i)
                    }, "dq_hash_output_load", subblock);
                    return new LoadInst(valueType, loadPtr, "dq_hash_output", subblock);
                }
            );
        }

        return genResult;
    }
#endif // MKQL_DISABLE_CODEGEN

private:
    void MakeStateForLLVM(TComputationContext& ctx, NUdf::TUnboxedValue& state) const {
        MakeState(ctx, state, true);
    }

    void MakeState(TComputationContext& ctx, NUdf::TUnboxedValue& state, const bool forLLVM = false) const {
        NYql::NUdf::TLoggerPtr logger = ctx.MakeLogger();
        NYql::NUdf::TLogComponentId logComponent = logger->RegisterComponent("DqHashCombine");
        UDF_LOG(logger, logComponent, NUdf::ELogLevel::Debug, TStringBuilder() << "State initialized");

        NYql::NUdf::TCounter rowCounter;

        if (ctx.CountersProvider) {
            TString id = TString(Operator_Aggregation) + "0";
            rowCounter = ctx.CountersProvider->GetCounter(id, Counter_OutputRows, false);
        }

        if (!BlockMode) {
            state = ctx.HolderFactory.Create<TWideAggregationState>(
                ctx, logger, logComponent, rowCounter, MemoryLimit, InputWidth, OutputTypes.size(), Nodes, WideFieldsIndex,
                KeyTypes, InputTypes, KeyItemTypes, StateItemTypes, forLLVM, IsAggregator, EnableSpilling, TestParams);
        } else {
            state = ctx.HolderFactory.Create<TBlockAggregationState>(
                ctx, logger, logComponent, rowCounter, MemoryLimit, InputTypes, OutputTypes, Nodes, WideFieldsIndex,
                KeyTypes, KeyItemTypes, StateItemTypes, MaxOutputBlockLen, forLLVM, IsAggregator, EnableSpilling, TestParams);
        }
    }

    const bool BlockMode;
    IComputationWideFlowNode *const Source;
    std::vector<TType*> InputTypes;
    std::vector<TType*> OutputTypes;
    const std::vector<TType*> KeyItemTypes;
    const std::vector<TType*> StateItemTypes;
    size_t InputWidth;
    const NDqHashOperatorCommon::TCombinerNodes Nodes;
    const TKeyTypes KeyTypes;
    const ui64 MemoryLimit;
    const size_t MaxOutputBlockLen;
    const ui32 WideFieldsIndex;
    const bool IsAggregator;
    const bool EnableSpilling;
    TDqHashCombineTestParams TestParams;
};

class TDqHashCombineStreamWrapper: public TMutableComputationNode<TDqHashCombineStreamWrapper>, public TDqHashCombineTestPoints
{
private:
    using TBaseComputation = TMutableComputationNode<TDqHashCombineStreamWrapper>;

public:
    TDqHashCombineStreamWrapper(
        TComputationMutables& mutables, IComputationNode* streamSource,
        const bool blockMode,
        const std::vector<TType*>& inputTypes, const std::vector<TType*>& outputTypes,
        size_t inputWidth, const std::vector<TType*>& keyItemTypes, const std::vector<TType*>& stateItemTypes,
        NDqHashOperatorCommon::TCombinerNodes&& nodes, TKeyTypes&& keyTypes, ui64 memoryLimit, size_t maxOutputBlockLen,
        const bool isAggregator, const bool enableSpilling
    )
        : TBaseComputation(mutables, EValueRepresentation::Boxed)
        , BlockMode(blockMode)
        , StreamSource(streamSource)
        , InputTypes(inputTypes)
        , OutputTypes(outputTypes)
        , StateItemTypes(stateItemTypes)
        , InputWidth(inputWidth)
        , Nodes(std::move(nodes))
        , KeyTypes(std::move(keyTypes))
        , KeyItemTypes(keyItemTypes)
        , MemoryLimit(memoryLimit)
        , MaxOutputBlockLen(maxOutputBlockLen)
        , WideFieldsIndex(mutables.IncrementWideFieldsIndex(InputWidth)) // Need to reserve this here, can't do it later after the Context is built
        , IsAggregator(isAggregator)
        , EnableSpilling(enableSpilling)
    {
    }

    // DoCalculate must return an object that encapsulates the node state;
    // we'll use the stream wrapper value to carry the state and the input stream along
    // TODO: separate UnboxedValue wrapper for the state is no longer necessary
    NUdf::TUnboxedValue DoCalculate(TComputationContext& ctx) const {
        TUnboxedValue boxedState;
        MakeState(ctx, boxedState);
        TUnboxedValue inputStream = StreamSource->GetValue(ctx);
        return ctx.HolderFactory.Create<TCombinerOutputStreamValue>(boxedState, inputStream);
    }

    virtual void DisableKeyPassthrough(const bool disable) override {
        TestParams.DisableKeyPassthrough = disable;
    }

    virtual void SetTestStateCallback(const TTestStateCallback& callback) override {
        TestParams.StateCallback = callback;
    }

    void SetStateSnapshotOnDestroy(const TTestStateSnapshotCallback& callback) override {
        TestParams.StateSnapshotOnDestroy = callback;
    }

private:
    void MakeState(TComputationContext& ctx, NUdf::TUnboxedValue& state) const {
        NYql::NUdf::TLoggerPtr logger = ctx.MakeLogger();
        NYql::NUdf::TLogComponentId logComponent = logger->RegisterComponent("DqHashCombine");
        UDF_LOG(logger, logComponent, NUdf::ELogLevel::Debug, TStringBuilder() << "State initialized");

        NYql::NUdf::TCounter rowCounter;

        if (ctx.CountersProvider) {
            TString id = TString(Operator_Aggregation) + "0";
            rowCounter = ctx.CountersProvider->GetCounter(id, Counter_OutputRows, false);
        }

        if (!BlockMode) {
            state = ctx.HolderFactory.Create<TWideAggregationState>(
                ctx, logger, logComponent, rowCounter, MemoryLimit, InputWidth, OutputTypes.size(), Nodes, WideFieldsIndex,
                KeyTypes, InputTypes, KeyItemTypes, StateItemTypes, false, IsAggregator, EnableSpilling, TestParams);
        } else {
            state = ctx.HolderFactory.Create<TBlockAggregationState>(
                ctx, logger, logComponent, rowCounter, MemoryLimit, InputTypes, OutputTypes, Nodes, WideFieldsIndex,
                KeyTypes, KeyItemTypes, StateItemTypes, MaxOutputBlockLen, false, IsAggregator, EnableSpilling, TestParams);
        }
    }

    void RegisterDependencies() const final {
        DependsOn(StreamSource);
        Nodes.RegisterDependencies(
            [this](IComputationNode* node){ this->DependsOn(node); },
            [this](IComputationExternalNode* node){ this->Own(node); }
        );
    }

    const bool BlockMode;
    IComputationNode *const StreamSource;
    std::vector<TType*> InputTypes;
    std::vector<TType*> OutputTypes;
    const std::vector<TType*> StateItemTypes;
    size_t InputWidth;
    const NDqHashOperatorCommon::TCombinerNodes Nodes;
    const TKeyTypes KeyTypes;
    const std::vector<TType*> KeyItemTypes;
    const ui64 MemoryLimit;
    const size_t MaxOutputBlockLen;
    const ui32 WideFieldsIndex;
    const bool IsAggregator;
    const bool EnableSpilling;
    TDqHashCombineTestParams TestParams;
};

IComputationNode* WrapDqHashOperator(TCallable& callable, const TComputationNodeFactoryContext& ctx, const EOperatorKind kind) {
    TDqHashOperatorParams params = ParseCommonDqHashOperatorParams(callable, ctx);

    auto inputComponents = GetWideComponents(callable.GetInput(NDqHashOperatorParams::Input).GetStaticType());
    std::vector<TType*> inputTypes;
    bool inputIsBlocks = UnwrapBlockTypes(inputComponents, inputTypes);

    const auto outputComponents = GetWideComponents(callable.GetType()->GetReturnType());
    std::vector<TType*> outputTypes;
    bool outputIsBlocks = UnwrapBlockTypes(outputComponents, outputTypes);

    MKQL_ENSURE(inputIsBlocks == outputIsBlocks, "Inconsistent input/output item types: mixing of blocks and non-blocks detected");

    const auto input = LocateNode(ctx.NodeLocator, callable, NDqHashOperatorParams::Input);

    const TTupleLiteral* operatorParams = AS_VALUE(TTupleLiteral, callable.GetInput(NDqHashOperatorParams::OperatorParams));

    ui64 memLimit = 0;
    bool enableSpilling = false;
    bool isAggregator = false;

    if (kind == EOperatorKind::Combiner) {
        memLimit = AS_VALUE(TDataLiteral, operatorParams->GetValue(NDqHashOperatorParams::CombineParamMemLimit))->AsValue().Get<ui64>();
        if (memLimit <= 0) {
            memLimit = DefaultMemoryLimit;
        }
    } else {
        isAggregator = true;
        enableSpilling = params.EnableSpilling;
    }

    size_t maxOutputBlockLen = 0;
    if (inputIsBlocks) {
        maxOutputBlockLen = CalcMaxBlockLenForOutput(outputTypes);
    }

    if (params.IsStream) {
        return new TDqHashCombineStreamWrapper(
            ctx.Mutables,
            input,
            inputIsBlocks,
            inputTypes,
            outputTypes,
            params.InputWidth,
            params.KeyItemTypes,
            params.StateItemTypes,
            std::move(params.Nodes),
            std::move(params.KeyTypes),
            memLimit > 0 ? memLimit : DefaultMemoryLimit,
            maxOutputBlockLen,
            isAggregator,
            enableSpilling);
    } else {
        IComputationWideFlowNode* flowInput = dynamic_cast<IComputationWideFlowNode*>(input);
        MKQL_ENSURE(flowInput != nullptr, "Flow input is expected to be IComputationWideFlowNode*");
        return new TDqHashCombineFlowWrapper(
            ctx.Mutables,
            flowInput,
            inputIsBlocks,
            inputTypes,
            outputTypes,
            params.InputWidth,
            params.KeyItemTypes,
            params.StateItemTypes,
            std::move(params.Nodes),
            std::move(params.KeyTypes),
            memLimit > 0 ? memLimit : DefaultMemoryLimit,
            maxOutputBlockLen,
            isAggregator,
            enableSpilling);
    }
}

IComputationNode* WrapDqHashAggregate(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    return WrapDqHashOperator(callable, ctx, EOperatorKind::Aggregator);
}

IComputationNode* WrapDqHashCombine(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    return WrapDqHashOperator(callable, ctx, EOperatorKind::Combiner);
}

}
}
