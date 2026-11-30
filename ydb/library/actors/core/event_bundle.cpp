#include "event_bundle.h"

#include <array>
#include <mutex>

#if defined(_asan_enabled_)
#include <sanitizer/asan_interface.h>
#endif

namespace NActors {
    namespace NEventBundle {
        namespace {
            constexpr size_t PageSize = 4096;
            constexpr size_t BlockAlignment = alignof(std::max_align_t);
            constexpr size_t MaxBlockSize = PageSize / 8;
            // Reserve one reference per possible allocation and one for the allocating thread.
            constexpr unsigned InitialRefs = PageSize / BlockAlignment + 1;

            struct TPage {
                std::atomic<unsigned> Refs{InitialRefs};

                void Release(unsigned count) noexcept {
                    if (Refs.fetch_sub(count, std::memory_order_acq_rel) == count) {
#if defined(_asan_enabled_)
                        __asan_unpoison_memory_region(this, PageSize);
#endif
                        this->~TPage();
                        ::operator delete(this, std::align_val_t(PageSize));
                    }
                }
            };

            thread_local constinit bool PageCursorAvailable = true;

            struct TPageCursor {
                TPage* Page = nullptr;
                size_t Offset = PageSize;
                unsigned Issued = 0;

                ~TPageCursor() {
                    // Later thread-local destructors can still create events.
                    PageCursorAvailable = false;
                    RetirePage();
                }

                void RetirePage() noexcept {
                    if (Page) {
                        Page->Release(InitialRefs - Issued);
                    }
                }

                void* Allocate(size_t size) {
                    if (size > PageSize - Offset) {
                        auto* next = ::new (::operator new(PageSize, std::align_val_t(PageSize))) TPage;
                        RetirePage();
                        Page = next;
                        Offset = AlignOffset(sizeof(TPage), BlockAlignment);
                        Issued = 0;
#if defined(_asan_enabled_)
                        __asan_poison_memory_region(reinterpret_cast<std::byte*>(Page) + Offset, PageSize - Offset);
#endif
                    }
                    auto* block = reinterpret_cast<std::byte*>(Page) + Offset;
                    Offset += AlignOffset(size, BlockAlignment);
                    ++Issued;
#if defined(_asan_enabled_)
                    __asan_unpoison_memory_region(block, size);
#endif
                    return block;
                }
            };
        }

        TAllocation* TAllocation::Allocate(size_t size, size_t alignment) {
            if (size <= MaxBlockSize && alignment <= BlockAlignment && PageCursorAvailable) {
                static thread_local TPageCursor cursor;
                return ::new (cursor.Allocate(size)) TAllocation(alignment, static_cast<ui16>(size));
            }
            void* memory = alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__
                ? ::operator new(size, std::align_val_t(alignment))
                : ::operator new(size);
            return ::new (memory) TAllocation(alignment, 0);
        }

        TAllocation* TAllocation::FromHandle(IEventHandle* handle) noexcept {
            return reinterpret_cast<TAllocation*>(reinterpret_cast<std::byte*>(handle) - HandleOffset);
        }

        void* TAllocation::Payload() noexcept {
            return reinterpret_cast<std::byte*>(this) + AlignOffset(HandleOffset + sizeof(IEventHandle), Alignment());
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
            const size_t pageBlockSize = PageBlockSize;
            this->~TAllocation();
            if (pageBlockSize) {
                auto* page = reinterpret_cast<TPage*>(reinterpret_cast<uintptr_t>(this) & ~(PageSize - 1));
#if defined(_asan_enabled_)
                __asan_poison_memory_region(this, pageBlockSize);
#endif
                page->Release(1);
            } else if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
                ::operator delete(this, std::align_val_t(alignment));
            } else {
                ::operator delete(this);
            }
        }

        IEventHandle* TAllocation::ConstructHandle(TBundledEventOptions&& options, THolder<IEventBase> event) {
            auto* storage = reinterpret_cast<std::byte*>(this) + HandleOffset;
            try {
                return ::new (storage) IEventHandle(options.Recipient, options.Sender, std::move(event),
                    options.Flags, options.Cookie, options.ForwardOnNondelivery, std::move(options.TraceId), true);
            } catch (...) {
                if (HasEmbeddedPayload()) {
                    event.Release()->~IEventBase();
                    Release(Event);
                }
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

        IEventHandle* CreateEnvelope(const TActorId& recipient, const TActorId& sender, IEventBase* event,
                IEventHandle::TEventFlags flags, ui64 cookie, const TActorId* forwardOnNondelivery, NWilson::TTraceId traceId) {
            THolder<IEventBase> owner(event);
            if (event->IsSerializable()) {
                return new IEventHandle(recipient, sender, owner.Release(), flags, cookie,
                    forwardOnNondelivery, std::move(traceId));
            }
            auto* allocation = TAllocation::Allocate(HandleOffset + sizeof(IEventHandle),
                std::max(alignof(TAllocation), alignof(IEventHandle)));
            try {
                return allocation->ConstructHandle({recipient, sender, flags, cookie, forwardOnNondelivery,
                    std::move(traceId)}, std::move(owner));
            } catch (...) {
                allocation->Release(TAllocation::Handle);
                throw;
            }
        }

        void TCookie::Destroy() noexcept {
            auto* allocation = Allocation;
            this->~TCookie();
            allocation->Release(TAllocation::Cookie);
        }
    }

    void IEventHandle::RegisterDetachedPayload() noexcept {
        auto* allocation = NEventBundle::TAllocation::FromHandle(this);
        if (allocation->HasEmbeddedPayload() && dynamic_cast<void*>(Event.Get()) == allocation->Payload()) {
            allocation->RegisterDetachedPayload();
        }
    }

    void IEventHandle::DestroyBundled(IEventHandle* event) noexcept {
        auto* allocation = NEventBundle::TAllocation::FromHandle(event);
        unsigned slots = NEventBundle::TAllocation::Handle;
        if (event->Event && allocation->HasEmbeddedPayload() && dynamic_cast<void*>(event->Event.Get()) == allocation->Payload()) {
            event->Event.Release()->~IEventBase();
            slots |= NEventBundle::TAllocation::Event;
        }
        event->~IEventHandle();
        allocation->Release(slots);
    }
}
