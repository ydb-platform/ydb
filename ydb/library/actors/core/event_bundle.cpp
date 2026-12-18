#include "event_bundle.h"

#include <array>
#include <mutex>

namespace NActors {
    namespace NEventBundle {
        TAllocation* TAllocation::Allocate(size_t size, size_t alignment) {
            void* memory = alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__
                ? ::operator new(size, std::align_val_t(alignment))
                : ::operator new(size);
            return ::new (memory) TAllocation(alignment, size);
        }

        TAllocation* TAllocation::FromHandle(IEventHandle* handle) noexcept {
            return reinterpret_cast<TAllocation*>(reinterpret_cast<std::byte*>(handle) - HandleOffset);
        }

        void* TAllocation::Payload() noexcept {
            return reinterpret_cast<std::byte*>(this) + PayloadOffset(Alignment());
        }

        bool TAllocation::OwnsPayload(IEventBase* event) noexcept {
            return event && HasEmbeddedPayload() && dynamic_cast<void*>(event) == Payload();
        }

        void TAllocation::AddBeforePublish(ESlot slot) noexcept {
            const unsigned live = Live.load(std::memory_order_relaxed);
            Y_DEBUG_ABORT_UNLESS(!(live & slot));
            Live.store(live | slot, std::memory_order_relaxed);
        }

        void TAllocation::Release(unsigned slots) noexcept {
            // A sole owner already has exclusive access. Other slots can only disappear after publication.
            if (Live.load(std::memory_order_acquire) != slots) {
                const unsigned live = Live.fetch_and(~slots, std::memory_order_acq_rel);
                Y_DEBUG_ABORT_UNLESS((live & slots) == slots, "Bundled event slots %u were released twice", slots);
                if (live != slots) {
                    return;
                }
            }
            const size_t alignment = Alignment();
            const size_t size = Size;
            this->~TAllocation();
            if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
                ::operator delete(this, size, std::align_val_t(alignment));
            } else {
                ::operator delete(this, size);
            }
        }

        IEventHandle* TAllocation::ConstructHandle(TBundledEventOptions&& options, THolder<IEventBase> event) {
            auto* storage = reinterpret_cast<std::byte*>(this) + HandleOffset;
            try {
                return ::new (storage) IEventHandle(options.Recipient, options.Sender, std::move(event),
                    options.Flags, options.Cookie, options.ForwardOnNondelivery, std::move(options.TraceId), true);
            } catch (...) {
                event.Release()->~IEventBase();
                Release(Event);
                throw;
            }
        }

        namespace {
            // A detached payload and its old envelope may die in either order. Keep
            // their association only while ordinary delete owns the payload.
            struct TBucket {
                std::mutex Mutex;
                std::atomic<TAllocation*> Head{nullptr};
            };

            TBucket& PayloadBucket(void* payload) noexcept {
                static constinit std::array<TBucket, 1024> buckets{};
                const auto address = reinterpret_cast<uintptr_t>(payload);
                return buckets[((address >> 4) ^ (address >> 14)) % buckets.size()];
            }
        }

        void TAllocation::RegisterDetachedPayload() noexcept {
            auto& bucket = PayloadBucket(Payload());
            std::lock_guard guard(bucket.Mutex);
            Next = bucket.Head.load(std::memory_order_relaxed);
            bucket.Head.store(this, std::memory_order_relaxed);
        }

        bool ReleasePayload(void* payload) noexcept {
            auto& bucket = PayloadBucket(payload);
            if (!bucket.Head.load(std::memory_order_relaxed)) {
                return false;
            }
            TAllocation* allocation;
            {
                std::lock_guard guard(bucket.Mutex);
                auto* head = bucket.Head.load(std::memory_order_relaxed);
                auto** link = &head;
                while (*link && (*link)->Payload() != payload) {
                    link = &(*link)->Next;
                }
                if (!*link) {
                    return false;
                }
                allocation = *link;
                *link = allocation->Next;
                bucket.Head.store(head, std::memory_order_relaxed);
            }
            allocation->Release(TAllocation::Event);
            return true;
        }

        void TCookie::Destroy() noexcept {
            auto* allocation = Allocation;
            this->~TCookie();
            allocation->Release(TAllocation::Cookie);
        }
    }

    void IEventHandle::RegisterDetachedPayload() noexcept {
        auto* allocation = NEventBundle::TAllocation::FromHandle(this);
        if (allocation->OwnsPayload(Event.Get())) {
            allocation->RegisterDetachedPayload();
        }
    }

    void IEventHandle::DestroyBundled(IEventHandle* event) noexcept {
        auto* allocation = NEventBundle::TAllocation::FromHandle(event);
        unsigned slots = NEventBundle::TAllocation::Handle;
        if (allocation->OwnsPayload(event->Event.Get())) {
            event->Event.Release()->~IEventBase();
            slots |= NEventBundle::TAllocation::Event;
        }
        event->~IEventHandle();
        allocation->Release(slots);
    }
}
