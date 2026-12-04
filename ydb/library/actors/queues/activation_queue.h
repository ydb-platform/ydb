#pragma once

#include "mpmc_ring_queue_v4_correct.h"

namespace NActors {

class TRingActivationQueueV4 {
    NThreading::TPadded<std::atomic_bool> IsNeedToWriteToOldQueue = false;
    NThreading::TPadded<TMPMCRingQueueV4Correct<20>> ActivationQueue;
    NThreading::TPadded<TUnorderedCache<ui32, 512, 4>> OldActivationQueue;
    NThreading::TPadded<std::atomic_uint64_t> RevolvingCounter = 0;

public:
    TRingActivationQueueV4(ui32 readersCount)
        : ActivationQueue(readersCount)
    {}

    void Push(ui32 activation, ui64 revolvingCounter) {
        if (!IsNeedToWriteToOldQueue.load(std::memory_order_acquire)) {
            if (ActivationQueue.TryPush(activation)) {
                return;
            }
            IsNeedToWriteToOldQueue.store(true, std::memory_order_release);
        }
        if (!revolvingCounter) {
            revolvingCounter = RevolvingCounter.fetch_add(1, std::memory_order_relaxed);
        }
        OldActivationQueue.Push(activation, AtomicIncrement(revolvingCounter));
    }

    ui32 Pop(ui64 revolvingCounter) {
        std::optional<ui32> activation = ActivationQueue.TryPop();
        if (activation) {
            return *activation;
        }
        if (IsNeedToWriteToOldQueue.load(std::memory_order_acquire)) {
            return OldActivationQueue.Pop(revolvingCounter);
        }
        return 0;
    }

};

} // NActors
