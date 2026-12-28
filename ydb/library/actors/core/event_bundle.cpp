#include "event_bundle.h"

namespace NActors {
    namespace NEventBundle {
        TAllocation* TAllocation::Allocate(size_t payloadSize, size_t alignment) {
            alignment = std::max(alignment, alignof(TAllocation));
            const size_t offset = AlignOffset(PrefixSize, alignment);
            if (payloadSize > SIZE_MAX - offset) {
                throw std::bad_alloc();
            }
            const size_t size = offset + payloadSize;
            void* memory = alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__
                ? ::operator new(size, std::align_val_t(alignment))
                : ::operator new(size);
            return ::new (static_cast<std::byte*>(memory) + (offset - PrefixSize)) TAllocation(size, alignment);
        }

        TAllocation* TAllocation::FromPayload(void* payload) noexcept {
            return reinterpret_cast<TAllocation*>(static_cast<std::byte*>(payload) - PrefixSize);
        }

        TAllocation* TAllocation::FromHandle(IEventHandle* handle) noexcept {
            return reinterpret_cast<TAllocation*>(reinterpret_cast<std::byte*>(handle) - sizeof(TAllocation));
        }

        void* TAllocation::Payload() noexcept {
            return reinterpret_cast<std::byte*>(this) + PrefixSize;
        }

        void* AllocatePayload(size_t size, size_t alignment) {
            return TAllocation::Allocate(size, alignment)->Payload();
        }

        void ReleasePayload(void* payload) noexcept {
            TAllocation::FromPayload(payload)->Release(TAllocation::Event);
        }

        bool TAllocation::ClaimHandle() noexcept {
            // Only the exclusive payload owner can claim the slot. Never reuse
            // it after Release/Forward: the old handle may die on another thread.
            if (HandleIssued) {
                return false;
            }
            HandleIssued = true;
            AddBeforePublish(Handle);
            return true;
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
            const size_t alignment = size_t(1) << AlignmentShift;
            const size_t size = Size;
            auto* memory = reinterpret_cast<std::byte*>(this) - (AlignOffset(PrefixSize, alignment) - PrefixSize);
            this->~TAllocation();
            if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
                ::operator delete(memory, size, std::align_val_t(alignment));
            } else {
                ::operator delete(memory, size);
            }
        }

        void TCookie::Destroy() noexcept {
            auto* allocation = Allocation;
            this->~TCookie();
            allocation->Release(TAllocation::Cookie);
        }
    }

    IEventHandle* IEventHandle::Create(const TActorId& recipient, const TActorId& sender, IEventBase* ev,
                                       TEventFlags flags, ui64 cookie, const TActorId* forwardOnNondelivery,
                                       NWilson::TTraceId traceId) {
        std::unique_ptr<IEventBase> owner(ev);
        if (void* payload = ev->LocalPayloadStorage()) {
            auto* allocation = NEventBundle::TAllocation::FromPayload(payload);
            if (allocation->ClaimHandle()) {
                auto* storage = static_cast<std::byte*>(payload) - sizeof(IEventHandle);
                try {
                    return ::new (storage) IEventHandle(recipient, sender, std::move(owner), flags, cookie,
                        forwardOnNondelivery, std::move(traceId), true);
                } catch (...) {
                    allocation->Release(NEventBundle::TAllocation::Handle);
                    throw;
                }
            }
        }
        return new IEventHandle(recipient, sender, std::move(owner), flags, cookie,
            forwardOnNondelivery, std::move(traceId), false);
    }

    void IEventHandle::DestroyBundled(IEventHandle* event) noexcept {
        auto* allocation = NEventBundle::TAllocation::FromHandle(event);
        unsigned slots = NEventBundle::TAllocation::Handle;
        if (event->Event && event->Event->LocalPayloadStorage() == allocation->Payload()) {
            event->Event.release()->~IEventBase();
            slots |= NEventBundle::TAllocation::Event;
        }
        event->~IEventHandle();
        allocation->Release(slots);
    }
}
