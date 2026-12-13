
#include "pool.h"

#include <util/generic/yexception.h>

TMemoryPool::IGrowPolicy* TMemoryPool::TLinearGrow::Instance() noexcept {
    return SingletonWithPriority<TLinearGrow, 0>();
}

TMemoryPool::IGrowPolicy* TMemoryPool::TExpGrow::Instance() noexcept {
    return SingletonWithPriority<TExpGrow, 0>();
}

void TMemoryPool::AddChunk(size_t hint) {
    size_t remaining = Max<size_t>();
    if (Y_UNLIKELY(AllocationLimit_ != Max<size_t>())) {
        const auto reserved = MemoryAllocated() + MemoryWaste();
        remaining = AllocationLimit_ - Min(AllocationLimit_, reserved);
        if (remaining < sizeof(TChunk) || hint > remaining - sizeof(TChunk)) {
            ythrow yexception() << "Memory pool allocation limit exceeded, allowed: " << AllocationLimit_;
        }
    }

    const size_t dataLen = Min(Max(BlockSize_, hint), remaining - sizeof(TChunk));
    size_t allocSize = dataLen + sizeof(TChunk);
    if (Options_.RoundUpToNextPowerOfTwo) {
        allocSize = Min(FastClp2(allocSize), remaining);
    }
    TBlock nb = Alloc_->Allocate(allocSize);
    if (Y_UNLIKELY(nb.Len > remaining)) {
        Alloc_->Release(nb);
        ythrow yexception() << "Memory pool allocation limit exceeded, allowed: " << AllocationLimit_;
    }

    // Add previous chunk's stats
    if (Current_ != &Empty_) {
        MemoryAllocatedBeforeCurrent_ += Current_->Used();
        MemoryWasteBeforeCurrent_ += Current_->Left();
    }

    BlockSize_ = GrowPolicy_->Next(dataLen);
    Current_ = new (nb.Data) TChunk(nb.Len - sizeof(TChunk));
    Chunks_.PushBack(Current_);
}

size_t TMemoryPool::DoClear(bool keepfirst) noexcept {
    size_t chunksUsed = 0;
    while (!Chunks_.Empty()) {
        chunksUsed += 1;
        TChunk* c = Chunks_.PopBack();

        if (keepfirst && Chunks_.Empty()) {
            c->ResetChunk();
            Chunks_.PushBack(c);
            Current_ = c;
            BlockSize_ = c->BlockLength() - sizeof(TChunk);
            MemoryAllocatedBeforeCurrent_ = 0;
            MemoryWasteBeforeCurrent_ = 0;
            return chunksUsed;
        }

        TBlock b = {c, c->BlockLength()};

        c->~TChunk();
        Alloc_->Release(b);
    }

    Current_ = &Empty_;
    BlockSize_ = Origin_;
    MemoryAllocatedBeforeCurrent_ = 0;
    MemoryWasteBeforeCurrent_ = 0;
    return chunksUsed;
}
