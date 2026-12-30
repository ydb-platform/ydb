#pragma once

#include "event.h"
#include "scheduler_cookie.h"
#include "event_load.h"
#include <util/system/type_name.h>

namespace NActors {
    template <typename TEv, ui32 TEventType>
    class TEventLocal: public TEventBase<TEv, TEventType> {
        template <class T, class... TArgs>
        friend T* NEventBundle::ConstructPayload(void*, TArgs&&...);

        // Only NewEvent and MakeBundledWithCookie reserve an envelope. Plain
        // new, stack objects and externally constructed events have no prefix.
        void* PayloadStorage = nullptr;

        void* LocalPayloadStorage() noexcept final {
            return PayloadStorage;
        }

        static void Destroy(TEventLocal* event, size_t size, size_t alignment) noexcept {
            void* storage = event->PayloadStorage;
            void* object = storage ? storage : dynamic_cast<void*>(event);
            event->~TEventLocal();
            if (storage) {
                NEventBundle::ReleasePayload(storage);
            } else if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
                ::operator delete(object, size, std::align_val_t(alignment));
            } else {
                ::operator delete(object, size);
            }
        }

    public:
        using TLocalEventBase = TEventLocal;

        bool HasBundledStorage() const noexcept {
            return PayloadStorage != nullptr;
        }

#ifdef ACTORSLIB_STRICT_LOCAL_EVENTS
        static void* operator new(size_t) = delete;
#endif

        static void operator delete(TEventLocal* event, std::destroying_delete_t, size_t size) noexcept {
            Destroy(event, size, __STDCPP_DEFAULT_NEW_ALIGNMENT__);
        }

        static void operator delete(TEventLocal* event, std::destroying_delete_t, size_t size,
                                    std::align_val_t alignment) noexcept {
            Destroy(event, size, static_cast<size_t>(alignment));
        }

        // Called only if ordinary new fails during construction.
        static void operator delete(void* object) noexcept {
            ::operator delete(object);
        }

        static void operator delete(void* object, std::align_val_t alignment) noexcept {
            ::operator delete(object, alignment);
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
