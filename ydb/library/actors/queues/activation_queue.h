#pragma once

#include "mpmc_ring_queue.h"

namespace NActors {

class TActivationQueue {
    NThreading::TPadded<std::atomic_bool> UseOverflowQueue = false;
    NThreading::TPadded<TMPMCRingQueue<20>> ActivationQueue;
    NThreading::TPadded<TUnorderedCache<ui32, 512, 4>> OverflowQueue;
    NThreading::TPadded<std::atomic_uint64_t> RevolvingCounter = 0;

public:
    TActivationQueue(ui32 readersCount)
        : ActivationQueue(readersCount)
    {}

    void Push(ui32 activation, ui64 revolvingCounter) {
        if (!UseOverflowQueue.load(std::memory_order_acquire)) {
            if (ActivationQueue.TryPush(activation)) {
                return;
            }
            UseOverflowQueue.store(true, std::memory_order_release);
        }
        if (!revolvingCounter) {
            revolvingCounter = RevolvingCounter.fetch_add(1, std::memory_order_relaxed);
        }
        OverflowQueue.Push(activation, AtomicIncrement(revolvingCounter));
    }

    ui32 Pop(ui64 revolvingCounter) {
        std::optional<ui32> activation = ActivationQueue.TryPop();
        if (activation) {
            return *activation;
        }
        if (UseOverflowQueue.load(std::memory_order_acquire)) {
            return OverflowQueue.Pop(revolvingCounter);
        }
        return 0;
    }

};

} // NActors
