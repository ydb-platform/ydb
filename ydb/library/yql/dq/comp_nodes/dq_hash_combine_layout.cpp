#include "dq_hash_combine_layout.h"

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/public/udf/sanitizer_utils/sanitizer_utils.h>
#include <yql/essentials/public/udf/udf_type_ops.h>

#include <util/generic/size_literals.h>
#include <util/system/unaligned_mem.h>
#include <util/system/yassert.h>

#include <cstring>
#include <type_traits>

namespace NKikimr::NMiniKQL {
namespace {

using NUdf::EDataSlot;
using NUdf::TUnboxedValue;
using NUdf::TUnboxedValuePod;

constexpr size_t StringHeaderSize = sizeof(*TUnboxedValuePod{}.AsRawStringValue());

TDqHashCombineTupleLayout::EStorage GetStorage(EDataSlot slot) {
    switch (slot) {
        case EDataSlot::Uint64:
        case EDataSlot::Int64:
        case EDataSlot::Double:
        case EDataSlot::Timestamp:
        case EDataSlot::Interval:
        case EDataSlot::Datetime64:
        case EDataSlot::Timestamp64:
        case EDataSlot::Interval64:
            return TDqHashCombineTupleLayout::EStorage::Native64;
        case EDataSlot::Uint32:
        case EDataSlot::Int32:
        case EDataSlot::Float:
        case EDataSlot::Datetime:
        case EDataSlot::Date32:
            return TDqHashCombineTupleLayout::EStorage::Native32;
        case EDataSlot::Uint16:
        case EDataSlot::Int16:
        case EDataSlot::Date:
            return TDqHashCombineTupleLayout::EStorage::Native16;
        default:
            return TDqHashCombineTupleLayout::EStorage::Unboxed;
    }
}

template <typename TEstimate>
std::optional<size_t> EstimateCompositeSize(TType* type, TEstimate&& estimate) {
    if (!type->IsTuple() && !type->IsStruct()) {
        return {};
    }
    const auto* tuple = type->IsTuple() ? AS_TYPE(TTupleType, type) : nullptr;
    const auto* structure = type->IsStruct() ? AS_TYPE(TStructType, type) : nullptr;
    const ui32 count = tuple ? tuple->GetElementsCount() : structure->GetMembersCount();
    // Tuple/struct contents are generally boxed into a TDirectArrayHolderInplace instance
    size_t result = sizeof(TUnboxedValuePod) + sizeof(TDirectArrayHolderInplace);
    for (ui32 i = 0; i < count; ++i) {
        const auto itemSize = estimate(i, tuple ? tuple->GetElementType(i) : structure->GetMemberType(i));
        if (!itemSize) {
            return {};
        }
        result += *itemSize;
    }
    return result;
}

std::optional<size_t> GetStaticUvSizeBound(TType* type) {
    if (type->IsOptional()) {
        return GetStaticUvSizeBound(AS_TYPE(TOptionalType, type)->GetItemType());
    }
    if (type->IsTagged()) {
        return GetStaticUvSizeBound(AS_TYPE(TTaggedType, type)->GetBaseType());
    }
    if (type->IsData()) {
        const auto slot = AS_TYPE(TDataType, type)->GetDataSlot();
        if (!slot) {
            return {};
        }
        switch (*slot) {
            case EDataSlot::Uuid:
                return sizeof(TUnboxedValuePod) + StringHeaderSize + NUdf::UUID_SIZE;
            case EDataSlot::DyNumber:
            case EDataSlot::Json:
            case EDataSlot::JsonDocument:
            case EDataSlot::Yson:
            case EDataSlot::Utf8:
            case EDataSlot::String:
                return {};
            default:
                return sizeof(TUnboxedValuePod);
        }
    }
    return EstimateCompositeSize(type, [](ui32, TType* itemType) { return GetStaticUvSizeBound(itemType); });
}

} // namespace

size_t GetDqHashCombineArenaPageSize(size_t recordSize, size_t spillRowSize) {
    constexpr size_t BaseBlock = TAlignedPagePool::POOL_PAGE_SIZE;
    constexpr size_t MaxBlock = 1_MB;
    constexpr size_t Overhead = sizeof(TAllocPageHeader) + NUdf::SANITIZER_EXTRA_ALLOCATION_SPACE;
    constexpr double Tolerance = 0.01;

    // Format reuses the same pages for packed groups and unpacked spill input
    const size_t required = std::max(recordSize, spillRowSize);
    if (required > MaxBlock - Overhead) {
        return required;
    }

    const auto utilization = [recordSize](size_t block) {
        const size_t records = (block - Overhead) / recordSize;
        return static_cast<double>(records * recordSize) / block;
    };
    // Each doubled MKQL block fits at least twice as many records
    for (size_t block = BaseBlock; block < MaxBlock; block *= 2) {
        if (block - Overhead < required) {
            continue;
        }
        if (recordSize <= BaseBlock - Overhead || utilization(block) + Tolerance >= utilization(MaxBlock)) {
            return block - Overhead;
        }
    }
    return MaxBlock - Overhead;
}

std::optional<size_t> TDqHashCombineTupleLayout::EstimateValueMemorySize(const TUnboxedValuePod& value, TType* type, bool estimateLists) {
    if (!value.HasValue() || value.IsEmbedded() || value.IsInvalid()) {
        return sizeof(TUnboxedValuePod);
    }
    if (value.IsString()) {
        return sizeof(TUnboxedValuePod) + StringHeaderSize + value.AsStringRef().Size();
    }
    if (!value.IsBoxed()) {
        return {};
    }
    while (type->IsOptional() || type->IsTagged()) {
        type = type->IsOptional() ? AS_TYPE(TOptionalType, type)->GetItemType() : AS_TYPE(TTaggedType, type)->GetBaseType();
    }
    if (estimateLists && type->IsList()) {
        const auto* holder = dynamic_cast<const TDirectArrayHolderInplace*>(value.AsRawBoxed());
        if (!holder) {
            // Empty lists share a holder, and lazy lists can also have a fast length
            if (value.HasFastListLength() && !value.GetListLength()) {
                return sizeof(TUnboxedValuePod);
            }
            return {};
        }

        auto* itemType = AS_TYPE(TListType, type)->GetItemType();
        size_t result = sizeof(TUnboxedValuePod) + sizeof(TDirectArrayHolderInplace);
        for (ui64 i = 0; i < holder->GetSize(); ++i) {
            const auto itemSize = EstimateValueMemorySize(holder->GetPtr()[i], itemType, estimateLists);
            if (!itemSize) {
                return {};
            }
            result += *itemSize;
        }
        return result;
    }
    if (!type->IsTuple() && !type->IsStruct()) {
        return {};
    }

    const ui32 count = type->IsTuple() ? AS_TYPE(TTupleType, type)->GetElementsCount() :
        AS_TYPE(TStructType, type)->GetMembersCount();
    if (!count) {
        return sizeof(TUnboxedValuePod) + sizeof(TDirectArrayHolderInplace);
    }

    static_assert(std::is_final_v<TDirectArrayHolderInplace>, "Memory estimation requires an exact holder type");
    const auto* holder = dynamic_cast<const TDirectArrayHolderInplace*>(value.AsRawBoxed());
    if (!holder) {
        return {};
    }
    MKQL_ENSURE(holder->GetSize() >= count, "Composite holder has fewer elements than its type");

    const auto* elements = holder->GetPtr();
    return EstimateCompositeSize(type, [&](ui32 index, TType* itemType) {
        return EstimateValueMemorySize(elements[index], itemType, estimateLists);
    });
}

TDqHashCombineTupleLayout::TDqHashCombineTupleLayout(TArrayRef<TType* const> types,
    const std::vector<bool>& nativeStrings, TArrayRef<const ui32> avgStates, const THolderFactory* holderFactory)
    : Types(types.begin(), types.end())
    , HolderFactory(holderFactory)
{
    Items.reserve(types.size());
    ui32 optionalNativeCount = 0;

    for (ui32 i = 0; i < types.size(); ++i) {
        TType* type = types[i];
        bool optional = false;
        bool nestedOptional = false;
        if (type->IsOptional()) {
            optional = true;
            type = AS_TYPE(TOptionalType, type)->GetItemType();
            nestedOptional = type->IsOptional();
        }

        TType* unpackedType = type;
        while (unpackedType->IsOptional()) {
            unpackedType = AS_TYPE(TOptionalType, unpackedType)->GetItemType();
        }
        std::optional<EDataSlot> slot;
        if (unpackedType->IsData()) {
            const auto dataSlot = AS_TYPE(TDataType, unpackedType)->GetDataSlot();
            if (dataSlot) {
                slot = dataSlot.GetRef();
            }
        }

        EStorage storage = !nestedOptional && type->IsData() && slot ? GetStorage(*slot) : EStorage::Unboxed;
        if (!nativeStrings.empty() && nativeStrings.at(i)) {
            MKQL_ENSURE(!nestedOptional && type->IsData() && slot &&
                (*slot == EDataSlot::String || *slot == EDataSlot::Utf8), "Invalid native string type");
            storage = EStorage::String;
        }
        if (std::find(avgStates.begin(), avgStates.end(), i) != avgStates.end()) {
            MKQL_ENSURE(HolderFactory && type->IsTuple(), "Native AVG requires a tuple and a holder factory");
            const auto* tuple = AS_TYPE(TTupleType, type);
            MKQL_ENSURE(tuple->GetElementsCount() == 2 && tuple->GetElementType(0)->IsData() && tuple->GetElementType(1)->IsData() &&
                AS_TYPE(TDataType, tuple->GetElementType(1))->GetSchemeType() == NUdf::TDataType<ui64>::Id,
                "Native AVG requires a sum and Uint64 count");
            slot = *AS_TYPE(TDataType, tuple->GetElementType(0))->GetDataSlot();
            MKQL_ENSURE(slot == EDataSlot::Double || slot == EDataSlot::Decimal, "Unexpected native AVG sum type");
            storage = EStorage::Avg;
        }
        TItem item{
            .LogicalIndex = i,
            .Offset = 0,
            .DataSlot = slot,
            .Storage = storage,
            .Optional = optional,
        };
        switch (storage) {
            case EStorage::Unboxed: ++UnboxedCount; break;
            case EStorage::String: ++StringCount; break;
            case EStorage::Native64: ++Native64Count; break;
            case EStorage::Native32: ++Native32Count; break;
            case EStorage::Native16: ++Native16Count; break;
            case EStorage::Avg: ++AvgCount; break;
        }
        if (optional && storage != EStorage::Unboxed && storage != EStorage::String) {
            item.ValidityOffset = sizeof(ui32) * (optionalNativeCount / 32);
            item.ValidityMask = ui32{1} << (optionalNativeCount % 32);
            ++optionalNativeCount;
        }
        Items.push_back(item);
    }

    std::stable_sort(Items.begin(), Items.end(), [](const TItem& left, const TItem& right) {
        return left.Storage < right.Storage;
    });

    ValidityWordCount = (optionalNativeCount + 31) / 32;
    const size_t native64Offset = UnboxedCount * sizeof(TUnboxedValuePod) + StringCount * sizeof(TDqHashCombineString);
    ValidityOffset = native64Offset + Native64Count * sizeof(ui64);
    const size_t native32Offset = ValidityOffset + ValidityWordCount * sizeof(ui32);
    const size_t native16Offset = native32Offset + Native32Count * sizeof(ui32);
    Size = native16Offset + Native16Count * sizeof(ui16);
    if (AvgCount) {
        Size = AlignUp<size_t>(Size, sizeof(ui64));
    }

    size_t unboxed = 0;
    size_t string = 0;
    size_t native64 = 0;
    size_t native32 = 0;
    size_t native16 = 0;
    for (auto& item : Items) {
        if (item.ValidityMask) {
            item.ValidityOffset += ValidityOffset;
        }
        switch (item.Storage) {
            case EStorage::Unboxed:
                item.Offset = unboxed++ * sizeof(TUnboxedValuePod);
                break;
            case EStorage::String:
                item.Offset = UnboxedCount * sizeof(TUnboxedValuePod) + string++ * sizeof(TDqHashCombineString);
                break;
            case EStorage::Native64:
                item.Offset = native64Offset + native64++ * sizeof(ui64);
                break;
            case EStorage::Native32:
                item.Offset = native32Offset + native32++ * sizeof(ui32);
                break;
            case EStorage::Native16:
                item.Offset = native16Offset + native16++ * sizeof(ui16);
                break;
            case EStorage::Avg:
                item.Offset = Size;
                Size = item.AvgCountOffset() + sizeof(ui64);
                break;
        }
    }
    LogicalItems = Items;
    std::sort(LogicalItems.begin(), LogicalItems.end(), [](const TItem& left, const TItem& right) {
        return left.LogicalIndex < right.LogicalIndex;
    });
}

void TDqHashCombineTupleLayout::PackAvg(const TItem& item, const TUnboxedValuePod& value, void* storage) const {
    if (item.Optional && !value) {
        auto* word = static_cast<char*>(storage) + item.ValidityOffset;
        WriteUnaligned<ui32>(word, ReadUnaligned<ui32>(word) & ~item.ValidityMask);
        return;
    }
    MKQL_ENSURE(value, "Empty value for required native AVG state");
    const auto sum = value.GetElement(0);
    const ui64 count = value.GetElement(1).Get<ui64>();
    auto* payload = static_cast<char*>(storage) + item.Offset;
    if (item.DataSlot == EDataSlot::Decimal) {
        WriteUnaligned<TUnboxedValuePod>(payload, sum);
    } else {
        WriteUnaligned<double>(payload, sum.Get<double>());
    }
    WriteUnaligned<ui64>(static_cast<char*>(storage) + item.AvgCountOffset(), count);
    if (item.Optional) {
        SetPresent(storage, item);
    }
}

TUnboxedValue TDqHashCombineTupleLayout::UnpackAvg(const TItem& item, const void* storage) const {
    if (item.Optional && !IsPresent(storage, item)) {
        return {};
    }
    TUnboxedValue* values = nullptr;
    TUnboxedValue result = HolderFactory->CreateDirectArrayHolder(2, values);
    values[0] = item.ReadAvgSum(storage);
    values[1] = TUnboxedValuePod(ReadUnaligned<ui64>(static_cast<const char*>(storage) + item.AvgCountOffset()));
    return result;
}

void TDqHashCombineTupleLayout::CopyWithRefs(const void* source, void* destination) const {
    std::memcpy(destination, source, Size);
    AcquireReferences(destination);
}

void TDqHashCombineTupleLayout::AcquireReferences(void* storage) const {
    auto* strings = reinterpret_cast<TDqHashCombineString*>(static_cast<char*>(storage) + UnboxedCount * sizeof(TUnboxedValuePod));
    size_t copied = 0;
    try {
        for (; copied < StringCount; ++copied) {
            strings[copied] = strings[copied].Copy();
        }
    } catch (...) {
        for (size_t i = 0; i < copied; ++i) {
            strings[i].Destroy();
        }
        Clear(storage);
        throw;
    }
    auto* values = static_cast<TUnboxedValuePod*>(storage);
    for (size_t i = 0; i < UnboxedCount; ++i) {
        values[i].Ref();
    }
}

void TDqHashCombineTupleLayout::UnpackCopy(const void* storage, TArrayRef<TUnboxedValue> values) const {
    Y_ABORT_UNLESS(values.size() == Items.size());
    for (const auto& item : Items) {
        values[item.LogicalIndex] = CopyItem(storage, item);
    }
}

void TDqHashCombineTupleLayout::Clear(void* storage) const noexcept {
    if (UnboxedCount || StringCount) {
        std::memset(storage, 0, UnboxedCount * sizeof(TUnboxedValuePod) + StringCount * sizeof(TDqHashCombineString));
    }
    if (ValidityWordCount) {
        std::memset(static_cast<char*>(storage) + ValidityOffset, 0, ValidityWordCount * sizeof(ui32));
    }
}

void TDqHashCombineTupleLayout::Destroy(void* storage) const noexcept {
    auto* values = static_cast<TUnboxedValuePod*>(storage);
    for (size_t i = 0; i < UnboxedCount; ++i) {
        values[i].UnRef();
        values[i] = TUnboxedValuePod{};
    }
    auto* strings = reinterpret_cast<TDqHashCombineString*>(values + UnboxedCount);
    for (size_t i = 0; i < StringCount; ++i) {
        strings[i].Destroy();
    }
}

std::optional<size_t> TDqHashCombineTupleLayout::GetStaticExternalMemorySize() const {
    if (StringCount) {
        return {};
    }
    size_t result = 0;
    for (const auto& item : Items) {
        if (item.Storage != EStorage::Unboxed) {
            continue;
        }
        const auto size = GetStaticUvSizeBound(Types[item.LogicalIndex]);
        if (!size) {
            return {};
        }
        result += *size - sizeof(TUnboxedValuePod);
    }
    return result;
}

std::optional<size_t> TDqHashCombineTupleLayout::EstimateExternalMemorySize(const void* storage) const {
    size_t result = 0;
    for (const auto& item : Items) {
        if (item.Storage == EStorage::String) {
            const auto& string = GetString(storage, item.LogicalIndex);
            if (string.IsExternal()) {
                result += AlignUp<size_t>(string.AsStringRef().Size(), MKQL_ALIGNMENT);
            }
            continue;
        }
        if (item.Storage != EStorage::Unboxed) {
            continue;
        }
        const auto& value = *reinterpret_cast<const TUnboxedValuePod*>(static_cast<const char*>(storage) + item.Offset);
        const auto size = EstimateValueMemorySize(value, Types[item.LogicalIndex]);
        if (!size) {
            return {};
        }
        result += *size - sizeof(TUnboxedValuePod);
    }
    return result;
}

} // namespace NKikimr::NMiniKQL
