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

    struct TBundledScheduledEvent {
        std::unique_ptr<IEventHandle> Event;
        TSchedulerCookieHolder OwnerCookie;
        TSchedulerCookieHolder SchedulerCookie;
    };

    namespace NEventBundle {
        // [alignment padding][allocation header][handle][payload][optional cookie]
        // The distance from either object to the header is independent of the
        // dynamic payload type, including over-aligned and multiply derived events.
        struct alignas(IEventHandle) TAllocation {
            enum ESlot : unsigned {
                Event = 1 << 0,
                Handle = 1 << 1,
                Cookie = 1 << 2,
            };

            static TAllocation* Allocate(size_t payloadSize, size_t alignment);
            static TAllocation* FromPayload(void* payload) noexcept;
            static TAllocation* FromHandle(IEventHandle* handle) noexcept;
            void* Payload() noexcept;
            bool ClaimHandle() noexcept;
            void AddBeforePublish(ESlot slot) noexcept;
            void Release(unsigned slots) noexcept;

        private:
            explicit TAllocation(size_t size, size_t alignment) noexcept
                : Size(size)
                , AlignmentShift(std::countr_zero(alignment))
            {}

            const size_t Size;
            std::atomic<unsigned> Live{Event};
            const ui8 AlignmentShift;
            bool HandleIssued = false;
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

        static_assert(sizeof(IEventHandle) % alignof(TAllocation) == 0);
        inline constexpr size_t PrefixSize = sizeof(TAllocation) + sizeof(IEventHandle);

        constexpr size_t PayloadOffset(size_t alignment) noexcept {
            return AlignOffset(PrefixSize, alignment);
        }

        inline std::unique_ptr<IEventHandle> Wrap(TBundledEventOptions&& options, IEventBase* event) {
            return IEventHandle::MakeUnique(options.Recipient, options.Sender, event, options.Flags,
                options.Cookie, options.ForwardOnNondelivery, std::move(options.TraceId));
        }
    }

    template <class TEv, class... TArgs>
    std::unique_ptr<IEventHandle> MakeBundled(TBundledEventOptions options, TArgs&&... args) {
        static_assert(std::is_base_of_v<typename TEv::TLocalEventBase, TEv>);
        return NEventBundle::Wrap(std::move(options), NewEvent<TEv>(std::forward<TArgs>(args)...));
    }

    // Move Event and Release() SchedulerCookie into Schedule. Detach OwnerCookie to cancel
    // or release the owner's reference after delivery. Dropping the bundle detaches both.
    template <class TEv, class... TArgs>
    TBundledScheduledEvent MakeBundledWithCookie(TBundledEventOptions options, TArgs&&... args) {
        using namespace NEventBundle;
        static_assert(std::is_base_of_v<typename TEv::TLocalEventBase, TEv>);
        constexpr size_t cookieOffset = AlignOffset(sizeof(TEv), alignof(TCookie));
        auto* allocation = TAllocation::Allocate(cookieOffset + sizeof(TCookie), std::max(alignof(TEv), alignof(TCookie)));
        auto* payload = static_cast<std::byte*>(allocation->Payload());
        auto* event = ConstructPayload<TEv>(payload, std::forward<TArgs>(args)...);
        auto handle = Wrap(std::move(options), event);
        auto* cookie = ::new (payload + cookieOffset) TCookie(allocation);
        allocation->AddBeforePublish(TAllocation::Cookie);
        return {std::move(handle), cookie, cookie};
    }
}
