#pragma once

#include <util/system/unaligned_mem.h>
#include <util/system/compiler.h>
#include <util/system/types.h>
#include <util/generic/bitops.h>
#include <util/generic/yexception.h>
#include <array>
#include <algorithm>
#include <functional>
#include <span>
#include <vector>

#include <yql/essentials/minikql/mkql_rh_hash_utils.h>
#include <yql/essentials/utils/is_pod.h>
#include <yql/essentials/utils/prefetch.h>

#include <util/digest/city.h>
#include <util/generic/scope.h>

namespace NKikimr::NMiniKQL {

template <typename TKey>
struct TDqRobinHoodBatchRequestItem {
    // input
    alignas(TKey) char KeyStorage[sizeof(TKey)];

    const TKey& GetKey() const {
        return *reinterpret_cast<const TKey*>(KeyStorage);
    }

    void ConstructKey(const TKey& key) {
        new (KeyStorage) TKey(key);
    }

    // intermediate data
    ui32 Hash;
    char* InitialIterator;
};


// TODO: only POD key & payloads are now supported
//
// This modification always uses the user-supplied hash and doesn't call any external hash functions.
// Also it doesn't mix a per-instance seed into the supplied hash value
// and doesn't perform Fibonacci hash value optimization.
// Users should do their own seeding/Fibonacci optimization.
template <typename TKey, typename TEqual, typename TAllocator>
class TDqRobinHoodHashSet {
public:
    static constexpr const ui32 PrefetchBatchSize = 64;

    static_assert(sizeof(TKey) <= sizeof(void*) * 4, "Key must be small enough for passing by value inside unaligned api.");
    static_assert(NYql::IsPod<TKey>, "Expected POD value type");

    using iterator = char*;
    using const_iterator = const char*;

protected:
    TEqual EqualLocal_;

public:
    struct TPSLStorage {
        i32 Distance;
        ui32 Hash;
        TPSLStorage()
            : Distance(-1)
            , Hash(0)
        {
        }
        explicit TPSLStorage(const ui32 hash)
            : Distance(0)
            , Hash(hash)
        {
        }
    };

    explicit TDqRobinHoodHashSet(TEqual equal, const ui64 initialCapacity)
        : EqualLocal_(std::move(equal))
        , Capacity_(initialCapacity)
        , CapacityShift_(64 - MostSignificantBit(initialCapacity))
        , Allocator_()
    {
        Y_ENSURE((Capacity_ & (Capacity_ - 1)) == 0);
        Init();
    }

    ~TDqRobinHoodHashSet() {
        if (Data_) {
            Allocator_.deallocate(Data_, DataEnd_ - Data_);
        }
    }

    TDqRobinHoodHashSet(const TDqRobinHoodHashSet&) = delete;
    TDqRobinHoodHashSet(TDqRobinHoodHashSet&&) = delete;
    void operator=(const TDqRobinHoodHashSet&) = delete;
    void operator=(TDqRobinHoodHashSet&&) = delete;

    // returns iterator
    Y_FORCE_INLINE char* Insert(TKey key, const ui32 hash, bool& isNew) {
        return InsertWithEqual(key, hash, isNew, EqualLocal_);
    }

    template <typename TProbeEqual>
    Y_FORCE_INLINE char* InsertWithEqual(TKey key, const ui32 hash, bool& isNew, TProbeEqual&& equal) {
        auto ptr = MakeIterator(hash, Data_, CapacityShift_, HashLeftShift_);
        auto ret = InsertImpl(key, hash, isNew, Data_, DataEnd_, ptr, equal);
        Size_ += isNew ? 1 : 0;
        return ret;
    }

    Y_FORCE_INLINE void Prefetch(const ui32 hash) {
        NYql::PrefetchForWrite(MakeIterator(hash, Data_, CapacityShift_, HashLeftShift_));
    }

    // should be called after Insert if isNew is true
    Y_FORCE_INLINE void CheckGrow() {
        if (RHHashTableNeedsGrow(Size_, Capacity_)) {
            Grow();
        }
    }

    ui64 GetCapacity() const {
        return Capacity_;
    }

    ui32 GetHashBitsConsumed() const {
        return HashLeftShift_ - 32;
    }

    // Copies entries without modifying the source; destinations must be distinct empty maps
    // Allocation failure leaves every destination unchanged
    void Split(std::span<TDqRobinHoodHashSet*> destinations) const {
        const size_t count = destinations.size();
        Y_ENSURE(count > 1 && (count & (count - 1)) == 0, "Split count must be a power of two greater than one");
        const ui32 splitBits = MostSignificantBit(count);
        const ui32 hashLeftShift = HashLeftShift_ + splitBits;
        Y_ENSURE(hashLeftShift < 64, "Split must leave hash bits for slot selection");

        std::vector<TDqRobinHoodHashSet*> sortedMaps(destinations.begin(), destinations.end());
        std::sort(sortedMaps.begin(), sortedMaps.end(), std::less<TDqRobinHoodHashSet*>{});
        Y_ENSURE(std::adjacent_find(sortedMaps.begin(), sortedMaps.end()) == sortedMaps.end(),
            "Split destinations must be distinct");

        struct TDestination {
            TDqRobinHoodHashSet* Map;
            char* Data;
            char* DataEnd;
            ui64 Size = 0;
            ui64 Capacity;
            ui32 CapacityShift;
        };
        std::vector<TDestination> targets(count);
        for (size_t i = 0; i < count; ++i) {
            auto* map = destinations[i];
            Y_ENSURE(map && map != this && map->Empty(), "Split requires empty destination maps distinct from the source");
            targets[i] = {map, map->Data_, map->DataEnd_, 0, map->Capacity_, map->CapacityShift_};
        }

        auto getTarget = [&](ui32 hash) {
            return (static_cast<ui64>(hash) << HashLeftShift_) >> (64 - splitBits);
        };
        for (auto iter = Begin(); iter != End(); Advance(iter)) {
            const auto psl = ReadUnaligned<TPSLStorage>(GetPslPtr(iter));
            if (psl.Distance >= 0) {
                ++targets[getTarget(psl.Hash)].Size;
            }
        }

        Y_DEFER {
            for (auto& target : targets) {
                if (target.Data != target.Map->Data_) {
                    target.Map->Allocator_.deallocate(target.Data, target.DataEnd - target.Data);
                }
            }
        };

        // Finish all allocations before writing to reusable destination buffers
        for (auto& target : targets) {
            if (target.Size >= target.Capacity / 2) {
                target.Capacity = FastClp2(2 * (target.Size + 1));
                Y_ENSURE(target.Capacity > target.Size, "Split destination capacity overflow");
                target.CapacityShift = 64 - MostSignificantBit(target.Capacity);
                target.Map->Allocate(target.Capacity, target.Data, target.DataEnd);
            }
        }

        struct TSplitRequest: TDqRobinHoodBatchRequestItem<TKey> {
            size_t Target;
        };
        std::array<TSplitRequest, PrefetchBatchSize> batch;
        ui32 batchLen = 0;
        auto flush = [&]() {
            for (ui32 i = 0; i < batchLen; ++i) {
                const auto& request = batch[i];
                const auto& target = targets[request.Target];
                InsertUnique(request.GetKey(), TPSLStorage(request.Hash), target.Data, target.DataEnd, request.InitialIterator);
            }
            batchLen = 0;
        };
        for (auto iter = Begin(); iter != End(); Advance(iter)) {
            const auto psl = ReadUnaligned<TPSLStorage>(GetPslPtr(iter));
            if (psl.Distance < 0) {
                continue;
            }
            auto& request = batch[batchLen++];
            request.ConstructKey(GetKeyValue(iter));
            request.Hash = psl.Hash;
            request.Target = getTarget(psl.Hash);
            const auto& target = targets[request.Target];
            request.InitialIterator = MakeIterator(psl.Hash, target.Data, target.CapacityShift, hashLeftShift);
            NYql::PrefetchForWrite(request.InitialIterator);
            if (batchLen == batch.size()) {
                flush();
            }
        }
        flush();

        for (auto& target : targets) {
            auto& map = *target.Map;
            std::swap(map.Data_, target.Data);
            std::swap(map.DataEnd_, target.DataEnd);
            map.Size_ = target.Size;
            map.Capacity_ = target.Capacity;
            map.CapacityShift_ = target.CapacityShift;
            map.HashLeftShift_ = hashLeftShift;
        }
    }

    void Clear() {
        char* ptr = Data_;
        for (ui64 i = 0; i < Capacity_; ++i) {
            WriteUnaligned<i32>(&static_cast<TPSLStorage*>(GetPslPtr(ptr))->Distance, -1);
            ptr += GetCellSize();
        }
        Size_ = 0;
    }

    bool Empty() const {
        return !Size_;
    }

    ui64 GetSize() const {
        return Size_;
    }

    const char* Begin() const {
        return Data_;
    }

    const char* End() const {
        return DataEnd_;
    }

    char* Begin() {
        return Data_;
    }

    char* End() {
        return DataEnd_;
    }

    void Advance(char*& ptr) const {
        ptr += GetCellSize();
    }

    void Advance(const char*& ptr) const {
        ptr += GetCellSize();
    }

    bool IsValid(const char* ptr) const {
        return ReadUnaligned<i32>(&static_cast<const TPSLStorage*>(GetPslPtr(ptr))->Distance) >= 0;
    }

    // WARNING: Returns unaligned pointer! Use ReadUnaligned/WriteUnaligned for access
    static const void* GetPslPtr(const char* ptr) {
        return ptr;
    }

    // WARNING: Returns unaligned pointer! Use ReadUnaligned/WriteUnaligned for access
    static const void* GetKeyPtr(const char* ptr) {
        return ptr + sizeof(TPSLStorage);
    }

    // WARNING: Returns unaligned pointer! Use ReadUnaligned/WriteUnaligned for access
    static void* GetKeyPtr(char* ptr) {
        return ptr + sizeof(TPSLStorage);
    }

    static TKey GetKeyValue(const char* ptr) {
        return ReadUnaligned<TKey>(GetKeyPtr(ptr));
    }

    // WARNING: Returns unaligned pointer! Use ReadUnaligned/WriteUnaligned for access
    static void* GetPslPtr(char* ptr) {
        return ptr;
    }

    static constexpr ui32 GetCellSize() {
        return sizeof(TPSLStorage) + sizeof(TKey);
    }

private:
    struct TInternalBatchRequestItem: TDqRobinHoodBatchRequestItem<TKey> {
        char* OriginalIterator;
    };

    static Y_FORCE_INLINE char* MakeIterator(const ui32 hash, char* data, ui32 capacityShift, ui32 hashLeftShift) {
        // Use the most significant remaining hash bits; larger capacities leave zeroes in the lower slot bits
        // Affects performance somewhat but at least you can have humongous hash maps
        ui64 bucket = (static_cast<ui64>(hash) << hashLeftShift) >> capacityShift;
        char* ptr = data + GetCellSize() * bucket;
        return ptr;
    }

    template <typename TProbeEqual>
    Y_FORCE_INLINE char* InsertImpl(TKey key, const ui32 hash, bool& isNew, char* data, char* dataEnd, char* ptr, TProbeEqual& equal) {
        isNew = false;
        TPSLStorage psl(hash);
        char* returnPtr;
        for (;;) {
            auto* pslPtr = GetPslPtr(ptr);
            TPSLStorage pslData = ReadUnaligned<TPSLStorage>(pslPtr);
            i32 pslDistance = pslData.Distance;
            if (pslDistance < 0) {
                isNew = true;
                WriteUnaligned<TPSLStorage>(pslPtr, psl);
                SetKeyValue(ptr, key);
                return ptr;
            }

            ui64 pslHash = pslData.Hash;
            if (pslHash == psl.Hash && equal(GetKeyValue(ptr), key)) {
                return ptr;
            }

            if (psl.Distance > pslDistance) {
                returnPtr = ptr;

                // swap keys & states
                TKey ptrKey = GetKeyValue(ptr);
                WriteUnaligned<TPSLStorage>(pslPtr, psl);
                SetKeyValue(ptr, key);
                psl = pslData;
                key = ptrKey;

                isNew = true;

                ++psl.Distance;
                AdvancePointer(ptr, data, dataEnd);
                break;
            }

            ++psl.Distance;
            AdvancePointer(ptr, data, dataEnd);
        }

        InsertUnique(key, psl, data, dataEnd, ptr);
        return returnPtr;
    }

    static Y_FORCE_INLINE void InsertUnique(TKey key, TPSLStorage psl, char* data, char* dataEnd, char* ptr) {
        for (;;) {
            auto pslPtr = GetPslPtr(ptr);
            TPSLStorage pslData = ReadUnaligned<TPSLStorage>(pslPtr);
            i32 pslDistance = pslData.Distance;
            if (pslDistance < 0) {
                WriteUnaligned<TPSLStorage>(pslPtr, psl);
                SetKeyValue(ptr, key);
                return;
            }

            if (psl.Distance > pslDistance) {
                // swap keys & state
                TKey ptrKey = GetKeyValue(ptr);
                WriteUnaligned<TPSLStorage>(pslPtr, psl);
                SetKeyValue(ptr, key);
                psl = pslData;
                key = ptrKey;
            }

            ++psl.Distance;
            AdvancePointer(ptr, data, dataEnd);
        }
    }

    static void SetKeyValue(char* ptr, const TKey& key) {
        return WriteUnaligned<TKey>(GetKeyPtr(ptr), key);
    }

    Y_NO_INLINE void Grow() {
        auto newCapacity = Capacity_ * (HashLeftShift_ == 32 ? CalculateRHHashTableGrowFactor(Capacity_) : 2);
        ui32 newCapacityShift = 64 - MostSignificantBit(newCapacity);
        char *newData, *newDataEnd;
        Allocate(newCapacity, newData, newDataEnd);
        Y_DEFER {
            Allocator_.deallocate(newData, newDataEnd - newData);
        };

        std::array<TInternalBatchRequestItem, TDqRobinHoodHashSet::PrefetchBatchSize> batch;
        ui32 batchLen = 0;
        for (auto iter = Begin(); iter != End(); Advance(iter)) {
            TPSLStorage pslData = ReadUnaligned<TPSLStorage>(GetPslPtr(iter));
            if (pslData.Distance < 0) {
                continue;
            }

            if (batchLen == batch.size()) {
                CopyBatch({batch.data(), batchLen}, newData, newDataEnd);
                batchLen = 0;
            }

            auto& r = batch[batchLen++];
            r.ConstructKey(GetKeyValue(iter));
            r.OriginalIterator = iter;

            r.Hash = pslData.Hash;

            r.InitialIterator = MakeIterator(r.Hash, newData, newCapacityShift, HashLeftShift_);
            NYql::PrefetchForWrite(r.InitialIterator);
        }

        CopyBatch({batch.data(), batchLen}, newData, newDataEnd);

        Capacity_ = newCapacity;
        CapacityShift_ = newCapacityShift;
        std::swap(Data_, newData);
        std::swap(DataEnd_, newDataEnd);
    }

    Y_NO_INLINE void CopyBatch(std::span<TInternalBatchRequestItem> batch, char* newData, char* newDataEnd) {
        for (auto& r : batch) {
            bool isNew;
            InsertImpl(r.GetKey(), r.Hash, isNew, newData, newDataEnd, r.InitialIterator, EqualLocal_);
            Y_ASSERT(isNew);
        }
    }

    static void AdvancePointer(char*& ptr, char* begin, char* end) {
        ptr += GetCellSize();
        ptr = (ptr == end) ? begin : ptr;
    }

protected:
    void Init() {
        Allocate(Capacity_, Data_, DataEnd_);
    }

private:
    void Allocate(ui64 capacity, char*& data, char*& dataEnd) {
        ui64 bytes = capacity * GetCellSize();
        data = Allocator_.allocate(bytes);
        dataEnd = data + bytes;
        char* ptr = data;
        for (ui64 i = 0; i < capacity; ++i) {
            WriteUnaligned<i32>(&static_cast<TPSLStorage*>(GetPslPtr(ptr))->Distance, -1);
            ptr += GetCellSize();
        }
    }

private:
    ui64 Size_ = 0;
    ui64 Capacity_;
    ui32 CapacityShift_;
    ui32 HashLeftShift_ = 32;
    TAllocator Allocator_;
    char* Data_ = nullptr;
    char* DataEnd_ = nullptr;
};

} // namespace NKikimr::NMiniKQL
