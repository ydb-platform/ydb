#pragma once

#include "event_local.h"
#include "scheduler_cookie.h"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>

namespace NActors {

    struct TBundledEventOptions {
        TActorId Recipient;
        TActorId Sender = {};
        IEventHandle::TEventFlags Flags = 0;
        ui64 Cookie = 0; // Message correlation cookie.
        const TActorId* ForwardOnNondelivery = nullptr;
        NWilson::TTraceId TraceId = {};
    };

    namespace NEventBundle {
        struct TAllocation {
            enum ESlot : unsigned {
                Handle = 1 << 0,
                Event = 1 << 1,
                Cookie = 1 << 2,
            };

            static TAllocation* Allocate(size_t size, size_t alignment);
            static TAllocation* FromHandle(IEventHandle* handle) noexcept;
            void* Payload() noexcept;
            bool OwnsPayload(IEventBase* event) noexcept;
            bool HasEmbeddedPayload() const noexcept { return Live.load(std::memory_order_relaxed) & Event; }
            void RegisterDetachedPayload() noexcept;
            void AddBeforePublish(ESlot slot) noexcept;
            void Release(unsigned slots) noexcept;
            IEventHandle* ConstructHandle(TBundledEventOptions&& options, THolder<IEventBase> event);

        private:
            friend bool ReleasePayload(void*) noexcept;
            TAllocation* Next = nullptr;
            TAllocation(size_t alignment, size_t size) noexcept
                : AlignmentShift(std::countr_zero(alignment))
                , Size(size)
            {}

            // The handle bit also pins storage while the factory constructs the objects.
            std::atomic<unsigned> Live{Handle};
            const ui8 AlignmentShift;
            const size_t Size;
            size_t Alignment() const noexcept { return size_t(1) << AlignmentShift; }
        };

        class TCookie final : public NSchedulerCookie::TTwoWayCookie {
            TAllocation* const Allocation;

            void Destroy() noexcept override;

        public:
            explicit TCookie(TAllocation* allocation) noexcept
                : Allocation(allocation)
            {}
        };

        constexpr size_t AlignOffset(size_t offset, size_t alignment) noexcept {
            return (offset + alignment - 1) & ~(alignment - 1);
        }

        inline constexpr size_t HandleOffset = AlignOffset(sizeof(TAllocation), alignof(IEventHandle));

        constexpr size_t PayloadOffset(size_t alignment) noexcept {
            return AlignOffset(HandleOffset + sizeof(IEventHandle), alignment);
        }
    }

    struct TBundledScheduledEvent {
        std::unique_ptr<IEventHandle> Event;
        TSchedulerCookieHolder OwnerCookie;
        TSchedulerCookieHolder SchedulerCookie;
    };

    namespace NEventBundle {
        struct TFactory {
            template <class TEv, bool WithCookie, class... TArgs>
            static auto Make(TBundledEventOptions&& options, TArgs&&... args) {
                using TBase = typename TEv::TLocalEventBase;
                static_assert(std::is_base_of_v<TBase, TEv>,
                    "MakeBundled requires a TEventLocal event");

                using TDelete = void (*)(void*, size_t) noexcept;
                using TAlignedDelete = void (*)(void*, size_t, std::align_val_t) noexcept;
                static_assert(static_cast<TDelete>(&TEv::operator delete) == static_cast<TDelete>(&TBase::operator delete)
                    && static_cast<TAlignedDelete>(&TEv::operator delete) == static_cast<TAlignedDelete>(&TBase::operator delete)
                    && !requires(void* p) { TEv::operator delete(p); }
                    && !requires(void* p, std::align_val_t a) { TEv::operator delete(p, a); }
                    && !requires(TEv* p, std::destroying_delete_t t) { TEv::operator delete(p, t); }
                    && !requires(TEv* p, std::destroying_delete_t t) { TEv::operator delete(p, t, size_t{}); }
                    && !requires(TEv* p, std::destroying_delete_t t) { TEv::operator delete(p, t, std::align_val_t{}); }
                    && !requires(TEv* p, std::destroying_delete_t t) { TEv::operator delete(p, t, size_t{}, std::align_val_t{}); },
                    "A bundled payload must use its TEventLocal deallocator");

                constexpr size_t alignment = std::max({
                    alignof(TAllocation), alignof(IEventHandle), alignof(TEv),
                    WithCookie ? alignof(TCookie) : size_t(1)});
                constexpr size_t eventOffset = PayloadOffset(alignment);
                constexpr size_t eventEnd = eventOffset + sizeof(TEv);
                constexpr size_t cookieOffset = AlignOffset(eventEnd, alignof(TCookie));
                constexpr size_t size = WithCookie ? cookieOffset + sizeof(TCookie) : eventEnd;

                auto release = [](TAllocation* allocation) { allocation->Release(TAllocation::Handle); };
                std::unique_ptr<TAllocation, decltype(release)> storage(TAllocation::Allocate(size, alignment));
                auto* bytes = reinterpret_cast<std::byte*>(storage.get());
                auto* event = ::new (bytes + eventOffset) TEv(std::forward<TArgs>(args)...);
                storage->AddBeforePublish(TAllocation::Event);
                if (!TBase::HasBundledInstances.load(std::memory_order_relaxed)) {
                    TBase::HasBundledInstances.store(true, std::memory_order_relaxed);
                }
                auto* handle = storage->ConstructHandle(std::move(options), THolder<IEventBase>(event));
                auto* allocation = storage.release();

                if constexpr (WithCookie) {
                    auto* cookie = ::new (bytes + cookieOffset) TCookie(allocation);
                    allocation->AddBeforePublish(TAllocation::Cookie);
                    return TBundledScheduledEvent{std::unique_ptr<IEventHandle>(handle), cookie, cookie};
                } else {
                    return std::unique_ptr<IEventHandle>(handle);
                }
            }
        };
    }

    template <class TEv, class... TArgs>
    std::unique_ptr<IEventHandle> MakeBundled(TBundledEventOptions options, TArgs&&... args) {
        return NEventBundle::TFactory::Make<TEv, false>(std::move(options), std::forward<TArgs>(args)...);
    }

    // Move Event and Release() SchedulerCookie into Schedule. Detach OwnerCookie to cancel
    // or release the owner's reference after delivery. Dropping the bundle detaches both.
    template <class TEv, class... TArgs>
    TBundledScheduledEvent MakeBundledWithCookie(TBundledEventOptions options, TArgs&&... args) {
        return NEventBundle::TFactory::Make<TEv, true>(std::move(options), std::forward<TArgs>(args)...);
    }
}
