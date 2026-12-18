#pragma once

#include "event.h"
#include "scheduler_cookie.h"
#include "event_load.h"
#include <util/system/type_name.h>

namespace NActors {
    namespace NEventBundle {
        struct TFactory;
        bool ReleasePayload(void* payload) noexcept;
    }

    template <typename TEv, ui32 TEventType>
    class TEventLocal: public TEventBase<TEv, TEventType> {
        friend struct NEventBundle::TFactory;
        using TLocalEventBase = TEventLocal;
        // Keep this base free of instance data: callers decompose derived events with structured bindings.
        static inline constinit std::atomic<bool> HasBundledInstances{false};

    public:
        static void operator delete(void* payload, size_t size) noexcept {
            if (!HasBundledInstances.load(std::memory_order_relaxed) || !NEventBundle::ReleasePayload(payload)) {
                ::operator delete(payload, size);
            }
        }

        static void operator delete(void* payload, size_t size, std::align_val_t alignment) noexcept {
            if (!HasBundledInstances.load(std::memory_order_relaxed) || !NEventBundle::ReleasePayload(payload)) {
                ::operator delete(payload, size, alignment);
            }
        }

        TString ToStringHeader() const override {
            return TypeName<TEv>();
        }

        bool SerializeToArcadiaStream(TChunkSerializer* /*serializer*/) const override {
            Y_ABORT("Serialization of local event %s type %" PRIu32, TypeName<TEv>().data(), TEventType);
        }

        bool IsSerializable() const override {
            return false;
        }
    };

}
