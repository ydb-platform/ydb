#pragma once

#include "event.h"
#include "scheduler_cookie.h"
#include "event_load.h"
#include <util/system/type_name.h>

namespace NActors {
    namespace NEventBundle {
        void* AllocatePayload(size_t size, size_t alignment);
        void ReleasePayload(void* payload) noexcept;
    }

    template <typename TEv, ui32 TEventType>
    class TEventLocal: public TEventBase<TEv, TEventType> {
        // Keep this base free of data for structured bindings. A derived event
        // may have other bases, so recover the address of the complete object.
        void* LocalPayloadStorage() noexcept final {
            return dynamic_cast<void*>(this);
        }

    public:
        using TLocalEventBase = TEventLocal;

        static void* operator new(size_t size) {
            return NEventBundle::AllocatePayload(size, __STDCPP_DEFAULT_NEW_ALIGNMENT__);
        }

        static void* operator new(size_t size, std::align_val_t alignment) {
            return NEventBundle::AllocatePayload(size, static_cast<size_t>(alignment));
        }

        static void operator delete(void* payload) noexcept {
            NEventBundle::ReleasePayload(payload);
        }

        static void operator delete(void* payload, std::align_val_t) noexcept {
            NEventBundle::ReleasePayload(payload);
        }

        static void* operator new(size_t, void* storage) noexcept {
            return storage;
        }

        static void operator delete(void*, void*) noexcept {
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
