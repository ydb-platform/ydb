#pragma once

#include "dq_hash_combine_string.h"

#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <util/generic/array_ref.h>
#include <util/system/compiler.h>
#include <util/system/types.h>

#include <algorithm>
#include <optional>
#include <vector>

namespace NKikimr::NMiniKQL {

class THolderFactory;

class TDqHashCombineTupleLayout {
public:
    enum class EStorage : ui8 {
        Unboxed,
        String,
        Native64,
        Native32,
        Native16,
        Avg,
    };

    struct TItem {
        ui32 LogicalIndex;
        ui32 Offset;
        ui32 ValidityOffset = 0;
        ui32 ValidityMask = 0;
        std::optional<NUdf::EDataSlot> DataSlot;
        EStorage Storage;
        bool Optional = false;

        size_t AvgCountOffset() const {
            return Offset + (DataSlot == NUdf::EDataSlot::Decimal ? sizeof(NUdf::TUnboxedValuePod) : sizeof(double));
        }

        NUdf::TUnboxedValuePod ReadAvgSum(const void* storage) const;
    };

    explicit TDqHashCombineTupleLayout(TArrayRef<TType* const> types,
        const std::vector<bool>& nativeStrings = {}, TArrayRef<const ui32> avgStates = {}, const THolderFactory* holderFactory = nullptr);

    size_t GetSize() const noexcept { return Size; }
    size_t GetUnboxedCount() const noexcept { return UnboxedCount; }
    size_t GetStringCount() const noexcept { return StringCount; }
    size_t GetNative64Count() const noexcept { return Native64Count; }
    size_t GetNative32Count() const noexcept { return Native32Count; }
    size_t GetNative16Count() const noexcept { return Native16Count; }
    size_t GetValidityWordCount() const noexcept { return ValidityWordCount; }
    size_t GetValidityOffset() const noexcept { return ValidityOffset; }
    const std::vector<TItem>& GetItems() const noexcept { return Items; }

    Y_FORCE_INLINE void PackBorrowed(TArrayRef<const NUdf::TUnboxedValuePod> values, void* storage,
        TArrayRef<const TDqHashCombineString> strings = {}) const;
    Y_FORCE_INLINE void PackWithRefs(TArrayRef<const NUdf::TUnboxedValuePod> values, void* storage,
        TArrayRef<const TDqHashCombineString> strings = {}) const;
    void CopyWithRefs(const void* source, void* destination) const;
    Y_FORCE_INLINE void PackMove(TArrayRef<NUdf::TUnboxedValue> values, void* storage) const;
    template <typename TGetValue>
    Y_FORCE_INLINE void PackMoveFrom(void* storage, TGetValue&& getValue) const;
    template <typename TGetValue>
    Y_FORCE_INLINE void PackMoveReplacingFrom(void* storage, TGetValue&& getValue) const;
    void UnpackCopy(const void* storage, TArrayRef<NUdf::TUnboxedValue> values) const;
    template <typename TGetDestination>
    Y_FORCE_INLINE void UnpackCopyTo(const void* storage, TGetDestination&& getDestination) const;
    Y_FORCE_INLINE void UnpackMove(void* storage, TArrayRef<NUdf::TUnboxedValue> values) const;
    template <typename TSetValue>
    Y_FORCE_INLINE void UnpackMoveTo(void* storage, TSetValue&& setValue, bool unpackStrings = true) const;
    const TItem& GetLogicalItem(ui32 index) const { return LogicalItems[index]; }
    Y_FORCE_INLINE NUdf::TUnboxedValue CopyItem(const void* storage, const TItem& item) const;
    Y_FORCE_INLINE void ReplaceItem(void* storage, const TItem& item, NUdf::TUnboxedValue value) const;
    void Clear(void* storage) const noexcept;
    void Destroy(void* storage) const noexcept;

    Y_FORCE_INLINE bool Equals(const void* left, const void* right) const;
    inline bool EqualsLogical(const void* packed, TArrayRef<const NUdf::TUnboxedValuePod> logical,
        TArrayRef<const TDqHashCombineString> strings = {}) const;

    const TDqHashCombineString& GetString(const void* storage, size_t logicalIndex) const {
        const auto& item = LogicalItems[logicalIndex];
        Y_DEBUG_ABORT_UNLESS(item.Storage == EStorage::String);
        return *reinterpret_cast<const TDqHashCombineString*>(static_cast<const char*>(storage) + item.Offset);
    }

    std::optional<size_t> GetStaticExternalMemorySize() const;
    std::optional<size_t> EstimateExternalMemorySize(const void* storage) const;
    static std::optional<size_t> EstimateValueMemorySize(const NUdf::TUnboxedValuePod& value, TType* type, bool estimateLists = false);

private:
    void AcquireReferences(void* storage) const;
    Y_FORCE_INLINE bool IsPresent(const void* storage, const TItem& item) const;
    Y_FORCE_INLINE void SetPresent(void* storage, const TItem& item) const;
    template <typename T>
    Y_FORCE_INLINE void PackNativeItem(const TItem& item, const NUdf::TUnboxedValuePod& value, void* storage) const;
    template <typename T>
    Y_FORCE_INLINE NUdf::TUnboxedValuePod UnpackNativeItem(const TItem& item, const void* storage) const;
    void PackAvg(const TItem& item, const NUdf::TUnboxedValuePod& value, void* storage) const;
    NUdf::TUnboxedValue UnpackAvg(const TItem& item, const void* storage) const;

    std::vector<TItem> Items;
    std::vector<TItem> LogicalItems;
    std::vector<TType*> Types;
    size_t Size = 0;
    size_t UnboxedCount = 0;
    size_t StringCount = 0;
    size_t Native64Count = 0;
    size_t Native32Count = 0;
    size_t Native16Count = 0;
    size_t AvgCount = 0;
    size_t ValidityWordCount = 0;
    size_t ValidityOffset = 0;
    const THolderFactory* HolderFactory = nullptr;
};

template <size_t Alignment>
class TDqHashCombineRecordLayout {
public:
    static_assert(Alignment == 8 || Alignment == 16);

    TDqHashCombineRecordLayout(TArrayRef<TType* const> keyTypes, TArrayRef<TType* const> stateTypes,
        const std::vector<bool>& nativeStringKeys = {}, TArrayRef<const ui32> avgStates = {}, const THolderFactory* holderFactory = nullptr)
        : KeyLayout(keyTypes, nativeStringKeys)
        , StateLayout(stateTypes, {}, avgStates, holderFactory)
        , StateOffset(AlignUp(KeyLayout.GetSize()))
        , RecordSize(std::max(Alignment, AlignUp(StateOffset + StateLayout.GetSize())))
    {
    }

    static constexpr size_t GetAlignment() noexcept { return Alignment; }
    const TDqHashCombineTupleLayout& GetKeyLayout() const noexcept { return KeyLayout; }
    const TDqHashCombineTupleLayout& GetStateLayout() const noexcept { return StateLayout; }
    size_t GetStateOffset() const noexcept { return StateOffset; }
    size_t GetRecordSize() const noexcept { return RecordSize; }

    void Clear(void* record) const noexcept {
        KeyLayout.Clear(record);
        StateLayout.Clear(static_cast<char*>(record) + StateOffset);
    }

    void Destroy(void* record) const noexcept {
        StateLayout.Destroy(static_cast<char*>(record) + StateOffset);
        KeyLayout.Destroy(record);
    }

    template <typename TInsert>
    void PackAndInsert(TArrayRef<NUdf::TUnboxedValue> values, void* record, TInsert&& insert) const {
        Clear(record);
        try {
            const auto keyCount = KeyLayout.GetItems().size();
            KeyLayout.PackMove(values.first(keyCount), record);
            StateLayout.PackMove(values.subspan(keyCount), static_cast<char*>(record) + StateOffset);
            insert();
        } catch (...) {
            Destroy(record);
            throw;
        }
    }

    std::optional<size_t> GetStaticMemorySize() const {
        const auto key = KeyLayout.GetStaticExternalMemorySize();
        const auto state = StateLayout.GetStaticExternalMemorySize();
        if (!key || !state) {
            return {};
        }
        return RecordSize + *key + *state;
    }

    std::optional<size_t> EstimateMemorySize(const void* record) const {
        const auto key = KeyLayout.EstimateExternalMemorySize(record);
        const auto state = StateLayout.EstimateExternalMemorySize(
            static_cast<const char*>(record) + StateOffset);
        if (!key || !state) {
            return {};
        }
        return RecordSize + *key + *state;
    }

private:
    static constexpr size_t AlignUp(size_t value) noexcept {
        return (value + Alignment - 1) & ~(Alignment - 1);
    }

    TDqHashCombineTupleLayout KeyLayout;
    TDqHashCombineTupleLayout StateLayout;
    size_t StateOffset;
    size_t RecordSize;
};

#ifndef YDB_DQ_HASH_COMBINE_RECORD_ALIGNMENT
#define YDB_DQ_HASH_COMBINE_RECORD_ALIGNMENT 8
#endif

using TDqHashCombineLayout = TDqHashCombineRecordLayout<YDB_DQ_HASH_COMBINE_RECORD_ALIGNMENT>;

size_t GetDqHashCombineArenaPageSize(size_t recordSize, size_t spillRowSize);

struct TDqHashCombinePackedEqual {
    explicit TDqHashCombinePackedEqual(const TDqHashCombineTupleLayout* layout)
        : Layout(layout)
    {
    }

    bool operator()(const char* left, const char* right) const {
        return Layout->Equals(left, right);
    }

    const TDqHashCombineTupleLayout* Layout;
};

} // namespace NKikimr::NMiniKQL

#include "dq_hash_combine_layout-inl.h"
