#pragma once

#include "defs.h"
#include "actorid.h"
#ifdef USE_ACTOR_CALLSTACK
#include "callstack.h"
#endif
#include "event_load.h"

#include <ydb/library/actors/wilson/wilson_trace.h>

#include <util/system/hp_timer.h>
#include <util/generic/maybe.h>

#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace NInterconnect::NRdma {
    class IMemPool;
}

namespace NActors {
    class TChunkSerializer;
    class IActor;

    class IEventBase
        : TNonCopyable {
        // Non-null only for an explicitly reserved local payload.
        virtual void* LocalPayloadStorage() noexcept { return nullptr; }
        friend class IEventHandle;

    public:
        virtual ~IEventBase() {
        }

        virtual TString ToStringHeader() const = 0;
        virtual TString ToString() const {
            return ToStringHeader();
        }
        virtual ui32 CalculateSerializedSize() const {
            return 0;
        }
        virtual ui32 Type() const = 0;
        virtual bool SerializeToArcadiaStream(TChunkSerializer*) const = 0;
        virtual std::optional<TRope> SerializeToRope(IRcBufAllocator*) const {
            return std::nullopt;
        }
        virtual bool IsSerializable() const = 0;
        virtual ui32 CalculateSerializedSizeCached() const {
            return CalculateSerializedSize();
        }
        virtual TEventSerializationInfo CreateSerializationInfo(bool /*allowExternalDataChannel*/) const { return {}; }
    };

    namespace NEventBundle {
        void* AllocatePayload(size_t size, size_t alignment);
        void ReleasePayload(void* payload) noexcept;

        template <class TEv, class... TArgs>
        inline TEv* ConstructPayload(void* storage, TArgs&&... args) {
            try {
                auto* event = ::new (storage) TEv(std::forward<TArgs>(args)...);
                using TLocal = typename TEv::TLocalEventBase;
                static_cast<TLocal*>(event)->PayloadStorage = storage;
                return event;
            } catch (...) {
                ReleasePayload(storage);
                throw;
            }
        }
    }

    // Local events reserve their first handle. Generic senders can use the
    // same factory for wire events, which retain their ordinary allocation.
    template <class TEv, class... TArgs>
    [[nodiscard]] inline TEv* NewEvent(TArgs&&... args) {
        if constexpr (requires { typename TEv::TLocalEventBase; }) {
            void* storage = NEventBundle::AllocatePayload(sizeof(TEv), alignof(TEv));
            return NEventBundle::ConstructPayload<TEv>(storage, std::forward<TArgs>(args)...);
        } else {
            return new TEv(std::forward<TArgs>(args)...);
        }
    }

    template <class TEv, class... TArgs>
    [[nodiscard]] inline std::unique_ptr<TEv> MakeEventUnique(TArgs&&... args) {
        return std::unique_ptr<TEv>(NewEvent<TEv>(std::forward<TArgs>(args)...));
    }

    template <typename TEventType>
    class TEventHandle;

    template <typename TEvent>
    concept TEventWithLoadSupport = requires {
        TEvent::Load;
    };

    // fat handle
    class IEventHandle : TNonCopyable {
        struct TOnNondelivery {
            TActorId Recipient;

            TOnNondelivery(const TActorId& recipient)
                : Recipient(recipient)
            {
            }
        };

        static const TEventSerializedData EmptyBuffer;

    public:
        typedef TAutoPtr<IEventHandle> TPtr;

    public:
        // Used by a mailbox intrusive list
        std::atomic<uintptr_t> NextLinkPtr;

    public:
        template <typename TEv>
        inline TEv* CastAsLocal() const noexcept {
            auto fits = GetTypeRewrite() == TEv::EventType;

            return fits ? static_cast<TEv*>(Event.get()) : nullptr;
        }

        template <typename TEv>
        inline TEv* StaticCastAsLocal() const noexcept {  // blind cast
            return static_cast<TEv*>(Event.get());
        }

        template <typename TEv>
        static TAutoPtr<TEventHandle<TEv>> Downcast(TAutoPtr<IEventHandle>&& ev) {
            Y_DEBUG_ABORT_UNLESS(ev->GetTypeRewrite() == TEv::EventType);

            return static_cast<typename TEv::THandle*>(ev.Release());
        };

        template <typename TEv>
        static TAutoPtr<IEventHandle> Upcast(TAutoPtr<TEventHandle<TEv>>&& ev) {
            return ev.Release();
        };

        template <typename TEventType>
        TEventType* Get() {
            Y_ENSURE(Type == TEventType::EventType,
                "Event type " << Type << " doesn't match the expected type " << TEventType::EventType
                << " class " << TypeName<TEventType>());

            if (!Event) {
                if constexpr (TEventWithLoadSupport<TEventType>) {
                    // Note: we require Load to return the correct derived type
                    // This makes sure static_cast below is always type-safe
                    TEventType* loaded = TEventType::Load(Buffer ? Buffer.Get() : &EmptyBuffer);
                    Event.reset(loaded);
                    Buffer.Reset();
                } else {
                    Y_ENSURE(false, "Event type " << Type << " cannot be loaded by class " << TypeName<TEventType>());
                }
            }

            if (Event) {
                return static_cast<TEventType*>(Event.get());
            }

            Y_ENSURE(false, "Failed to Load() event type " << Type << " class " << TypeName<TEventType>());
        }

        template <typename T>
        TAutoPtr<T> Release() {
            TAutoPtr<T> x = Get<T>();
            Y_UNUSED(Event.release());
            Buffer.Reset();
            return x;
        }

        // Note that ChannelBits bits in Flags are reserved for channel
        enum EFlags: ui32 {
            FlagTrackDelivery = 1 << 0,
            FlagForwardOnNondelivery = 1 << 1,
            FlagSubscribeOnSession = 1 << 2,
            FlagUseSubChannel = 1 << 3,
            FlagGenerateUnsureUndelivered = 1 << 4,
            FlagExtendedFormat = 1 << 5,
            FlagDebugTrackReceive = 1 << 6,
            FlagFailFastWhenDisconnected = 1 << 7,
            FlagDisablePayloadChecksums = 1 << 8, // When set, IC will not calculate or check XDC/RDMA checksums
            // System messages are handled by the actor runtime and must never
            // reach actor awaiters or the user state function.
            FlagSystemMessage = 1 << 9,
        };
        using TEventFlags = ui32;

        const ui32 Type;
        const TEventFlags Flags;
        const TActorId Recipient;
        TActorId Sender;
        const ui64 Cookie;
        const TScopeId OriginScopeId = TScopeId::LocallyGenerated; // filled in when the message is received from Interconnect

        // if set, used by ActorSystem/Interconnect to report tracepoints
        NWilson::TTraceId TraceId;

        // filled if feeded by interconnect session
        const TActorId InterconnectSession;

#ifdef ACTORSLIB_COLLECT_EXEC_STATS
        ::NHPTimer::STime SendTime;
#endif

        static const size_t ChannelBits = 12;
        static const size_t ChannelShift = (sizeof(ui32) << 3) - ChannelBits;

#ifdef USE_ACTOR_CALLSTACK
        TCallstack Callstack;
#endif
        ui16 GetChannel() const noexcept {
            return Flags >> ChannelShift;
        }

        ui64 GetSubChannel() const noexcept {
            return Flags & FlagUseSubChannel ? Sender.LocalId() : 0ULL;
        }

        static ui32 MakeFlags(ui32 channel, TEventFlags flags) {
            Y_ENSURE(channel < (1 << ChannelBits));
            Y_ENSURE(flags < (1 << ChannelShift));
            return (flags | (channel << ChannelShift));
        }

    private:
        std::unique_ptr<IEventBase> Event;
        TIntrusivePtr<TEventSerializedData> Buffer;

        TActorId RewriteRecipient;
        ui32 RewriteType;
        bool Bundled = false;

        std::unique_ptr<TOnNondelivery> OnNondeliveryHolder; // only for local events

        static void DestroyBundled(IEventHandle* event) noexcept;

    public:
        void Rewrite(ui32 typeRewrite, TActorId recipientRewrite) {
            RewriteRecipient = recipientRewrite;
            RewriteType = typeRewrite;
        }

        void DropRewrite() {
            RewriteRecipient = Recipient;
            RewriteType = Type;
        }

        const TActorId& GetRecipientRewrite() const {
            return RewriteRecipient;
        }

        ui32 GetTypeRewrite() const {
            return RewriteType;
        }

        TActorId GetForwardOnNondeliveryRecipient() const {
            return OnNondeliveryHolder ? OnNondeliveryHolder->Recipient : TActorId();
        }

#ifndef NDEBUG
        static inline thread_local bool TrackNextEvent = false;

        /**
         * Call this function in gdb before
         * sending the event you want to debug
         * and continue execution. __builtin_debugtrap/SIGTRAP
         * will stop gdb at the receiving point.
         * Currently, to get to Handle function you
         * also need to ascend couple frames (up, up) and step to
         * function you are searching for
         */
        static void DoTrackNextEvent();

        static TEventFlags ApplyGlobals(TEventFlags flags) {
            bool trackNextEvent = std::exchange(TrackNextEvent, false);
            return flags | (trackNextEvent ? FlagDebugTrackReceive : 0);
        }
#else
        Y_FORCE_INLINE static TEventFlags ApplyGlobals(TEventFlags flags) {
            return flags;
        }
#endif

        static void operator delete(IEventHandle* event, std::destroying_delete_t, size_t size) noexcept {
            if (event->Bundled) {
                DestroyBundled(event);
            } else {
                event->~IEventHandle();
                ::operator delete(event, size);
            }
        }

        static void operator delete(void* event) noexcept {
            ::operator delete(event);
        }

        static void operator delete(IEventHandle* event, std::destroying_delete_t, size_t size, std::align_val_t alignment) noexcept {
            event->~IEventHandle();
            ::operator delete(event, size, alignment);
        }

        static void operator delete(void* event, std::align_val_t alignment) noexcept {
            ::operator delete(event, alignment);
        }

    private:
        IEventHandle(const TActorId& recipient, const TActorId& sender, std::unique_ptr<IEventBase>&& ev, TEventFlags flags,
                     ui64 cookie, const TActorId* forwardOnNondelivery, NWilson::TTraceId&& traceId, bool bundled)
            : Type(ev->Type())
            , Flags(ApplyGlobals(flags))
            , Recipient(recipient)
            , Sender(sender)
            , Cookie(cookie)
            , TraceId(std::move(traceId))
#ifdef ACTORSLIB_COLLECT_EXEC_STATS
            , SendTime(0)
#endif
            , RewriteRecipient(Recipient)
            , RewriteType(Type)
            , Bundled(bundled)
        {
            if (forwardOnNondelivery)
                OnNondeliveryHolder = std::make_unique<TOnNondelivery>(*forwardOnNondelivery);
            Event = std::move(ev);
        }

    public:
#ifdef ACTORSLIB_STRICT_LOCAL_EVENTS
        template <class TEv> requires requires { typename TEv::TLocalEventBase; }
        IEventHandle(const TActorId&, const TActorId&, TEv*, TEventFlags = 0, ui64 = 0,
                     const TActorId* = nullptr, NWilson::TTraceId = {}) = delete;
#endif

        // Existing callers can still construct a separate envelope until they
        // migrate to New. Only the factories can use a payload's reserved storage.
        IEventHandle(const TActorId& recipient, const TActorId& sender, IEventBase* ev, TEventFlags flags = 0, ui64 cookie = 0,
                     const TActorId* forwardOnNondelivery = nullptr, NWilson::TTraceId traceId = {})
            : IEventHandle(recipient, sender, std::unique_ptr<IEventBase>(ev), flags, cookie, forwardOnNondelivery, std::move(traceId), false)
        {}

        // Takes ownership of ev. Forwarding a detached payload may require another
        // envelope because the original handle can still be in use.
        [[nodiscard]] static IEventHandle* New(const TActorId& recipient, const TActorId& sender, IEventBase* ev,
                                    TEventFlags flags = 0, ui64 cookie = 0,
                                    const TActorId* forwardOnNondelivery = nullptr, NWilson::TTraceId traceId = {});

        [[nodiscard]] static IEventHandle* New(ui32 type, TEventFlags flags, const TActorId& recipient, const TActorId& sender,
                                    TIntrusivePtr<TEventSerializedData> buffer, ui64 cookie,
                                    const TActorId* forwardOnNondelivery = nullptr, NWilson::TTraceId traceId = {}) {
            return new IEventHandle(type, flags, recipient, sender, std::move(buffer), cookie,
                forwardOnNondelivery, std::move(traceId));
        }

        [[nodiscard]] static IEventHandle* New(const TActorId& session, ui32 type, TEventFlags flags,
                                    const TActorId& recipient, const TActorId& sender,
                                    TIntrusivePtr<TEventSerializedData> buffer, ui64 cookie,
                                    TScopeId originScopeId, NWilson::TTraceId traceId) {
            return new IEventHandle(session, type, flags, recipient, sender, std::move(buffer), cookie,
                originScopeId, std::move(traceId));
        }

        template <class... TArgs>
        static std::unique_ptr<IEventHandle> MakeUnique(TArgs&&... args) {
            return std::unique_ptr<IEventHandle>(New(std::forward<TArgs>(args)...));
        }

        // Compatibility with callers that have not migrated to New and MakeUnique yet.
        [[nodiscard]] static IEventHandle* Create(const TActorId& recipient, const TActorId& sender, IEventBase* ev,
                                    TEventFlags flags = 0, ui64 cookie = 0,
                                    const TActorId* forwardOnNondelivery = nullptr, NWilson::TTraceId traceId = {}) {
            return New(recipient, sender, ev, flags, cookie, forwardOnNondelivery, std::move(traceId));
        }

        [[nodiscard]] static IEventHandle* Create(ui32 type, TEventFlags flags, const TActorId& recipient, const TActorId& sender,
                                    TIntrusivePtr<TEventSerializedData> buffer, ui64 cookie,
                                    const TActorId* forwardOnNondelivery = nullptr, NWilson::TTraceId traceId = {}) {
            return New(type, flags, recipient, sender, std::move(buffer), cookie, forwardOnNondelivery, std::move(traceId));
        }

        [[nodiscard]] static IEventHandle* Create(const TActorId& session, ui32 type, TEventFlags flags,
                                    const TActorId& recipient, const TActorId& sender,
                                    TIntrusivePtr<TEventSerializedData> buffer, ui64 cookie,
                                    TScopeId originScopeId, NWilson::TTraceId traceId) {
            return New(session, type, flags, recipient, sender, std::move(buffer), cookie, originScopeId, std::move(traceId));
        }

        template <class... TArgs>
        static std::unique_ptr<IEventHandle> CreateUnique(TArgs&&... args) {
            return MakeUnique(std::forward<TArgs>(args)...);
        }

        IEventHandle(ui32 type,
                     TEventFlags flags,
                     const TActorId& recipient,
                     const TActorId& sender,
                     TIntrusivePtr<TEventSerializedData> buffer,
                     ui64 cookie,
                     const TActorId* forwardOnNondelivery = nullptr,
                     NWilson::TTraceId traceId = {})
            : Type(type)
            , Flags(ApplyGlobals(flags))
            , Recipient(recipient)
            , Sender(sender)
            , Cookie(cookie)
            , TraceId(std::move(traceId))
#ifdef ACTORSLIB_COLLECT_EXEC_STATS
            , SendTime(0)
#endif
            , Buffer(std::move(buffer))
            , RewriteRecipient(Recipient)
            , RewriteType(Type)
        {
            if (forwardOnNondelivery)
                OnNondeliveryHolder = std::make_unique<TOnNondelivery>(*forwardOnNondelivery);
        }

        // Special ctor for events from interconnect.
        IEventHandle(const TActorId& session,
                     ui32 type,
                     TEventFlags flags,
                     const TActorId& recipient,
                     const TActorId& sender,
                     TIntrusivePtr<TEventSerializedData> buffer,
                     ui64 cookie,
                     TScopeId originScopeId,
                     NWilson::TTraceId traceId) noexcept
            : Type(type)
            , Flags(ApplyGlobals(flags))
            , Recipient(recipient)
            , Sender(sender)
            , Cookie(cookie)
            , OriginScopeId(originScopeId)
            , TraceId(std::move(traceId))
            , InterconnectSession(session)
#ifdef ACTORSLIB_COLLECT_EXEC_STATS
            , SendTime(0)
#endif
            , Buffer(std::move(buffer))
            , RewriteRecipient(Recipient)
            , RewriteType(Type)
        {
        }

        TIntrusivePtr<TEventSerializedData> GetChainBuffer();
        TIntrusivePtr<TEventSerializedData> ReleaseChainBuffer();

        // Serializes the event now and drops the IEventBase. Pass allowExternalDataChannel when the
        // session that will transmit it can route sections over an external data channel: the retained
        // serialization info decides whether that is still possible once the event is only a rope.
        void Preserialize(bool allowExternalDataChannel);

        ui32 GetSize() const {
            if (Buffer) {
                return Buffer->GetSize();
            } else if (Event) {
                return Event->CalculateSerializedSize();
            } else {
                return 0;
            }
        }

        bool HasBuffer() const {
            return bool(Buffer);
        }

        bool HasEvent() const {
            return bool(Event);
        }

        IEventBase* GetBase() {
            if (!Event) {
                if (!Buffer)
                    return nullptr;
                else
                    ythrow TWithBackTrace<yexception>() << "don't know how to load the event from buffer";
            }

            return Event.get();
        }

        TAutoPtr<IEventBase> ReleaseBase() {
            TAutoPtr<IEventBase> x = GetBase();
            Y_UNUSED(Event.release());
            Buffer.Reset();
            return x;
        }

        TAutoPtr<IEventHandle> Forward(const TActorId& dest) {
            if (Event)
                return New(dest, Sender, Event.release(), Flags, Cookie, nullptr, std::move(TraceId));
            else
                return New(Type, Flags, dest, Sender, Buffer, Cookie, nullptr, std::move(TraceId));
        }

        TString GetTypeName() const;
        TString ToString() const;

        [[nodiscard]] static std::unique_ptr<IEventHandle> Forward(std::unique_ptr<IEventHandle>&& ev, TActorId recipient);
        [[nodiscard]] static std::unique_ptr<IEventHandle> ForwardOnNondelivery(std::unique_ptr<IEventHandle>&& ev, ui32 reason, bool unsure = false);

        [[nodiscard]] static TAutoPtr<IEventHandle> Forward(TAutoPtr<IEventHandle>&& ev, TActorId recipient) {
            return Forward(std::unique_ptr<IEventHandle>(ev.Release()), recipient).release();
        }

        [[nodiscard]] static THolder<IEventHandle> Forward(THolder<IEventHandle>&& ev, TActorId recipient) {
            return THolder(Forward(std::unique_ptr<IEventHandle>(ev.Release()), recipient).release());
        }

        [[nodiscard]] static TAutoPtr<IEventHandle> ForwardOnNondelivery(TAutoPtr<IEventHandle>&& ev, ui32 reason, bool unsure = false) {
            return ForwardOnNondelivery(std::unique_ptr<IEventHandle>(ev.Release()), reason, unsure).release();
        }

        [[nodiscard]] static THolder<IEventHandle> ForwardOnNondelivery(THolder<IEventHandle>&& ev, ui32 reason, bool unsure = false) {
            return THolder(ForwardOnNondelivery(std::unique_ptr<IEventHandle>(ev.Release()), reason, unsure).release());
        }

        template<typename T>
        static TAutoPtr<T> Release(TAutoPtr<IEventHandle>& ev) {
            return ev->Release<T>();
        }

        template<typename T>
        static TAutoPtr<T> Release(THolder<IEventHandle>& ev) {
            return ev->Release<T>();
        }
    };

    template <typename TEventType>
    class TEventHandle: public IEventHandle {
        TEventHandle(); // we never made instance of TEventHandle

    public:
        typedef TAutoPtr<TEventHandle<TEventType>> TPtr;

    public:
        TEventType* Get() {
            return IEventHandle::Get<TEventType>();
        }

        TAutoPtr<TEventType> Release() {
            return IEventHandle::Release<TEventType>();
        }
    };

    static_assert(sizeof(TEventHandle<IEventBase>) == sizeof(IEventHandle), "expect sizeof(TEventHandle<IEventBase>) == sizeof(IEventHandle)");

    template <typename TEventType, ui32 EventType0>
    class TEventBase: public IEventBase {
    public:
        static constexpr ui32 EventType = EventType0;
        ui32 Type() const override {
            return EventType0;
        }
        // still abstract

        typedef TEventHandle<TEventType> THandle;
        typedef typename THandle::TPtr TPtr;
    };

#define DEFINE_SIMPLE_LOCAL_EVENT(eventType, header)                    \
    TString ToStringHeader() const override {                           \
        return TString(header);                                         \
    }                                                                   \
    bool SerializeToArcadiaStream(NActors::TChunkSerializer*) const override { \
        Y_ABORT("Local event " #eventType " is not serializable");       \
    }                                                                   \
    bool IsSerializable() const override {                              \
        return false;                                                   \
    }

#define DEFINE_SIMPLE_NONLOCAL_EVENT(eventType, header)                 \
    TString ToStringHeader() const override {                           \
        return TString(header);                                         \
    }                                                                   \
    bool SerializeToArcadiaStream(NActors::TChunkSerializer*) const override { \
        return true;                                                    \
    }                                                                   \
    static eventType* Load(const NActors::TEventSerializedData*) {      \
        return new eventType();                                         \
    }                                                                   \
    bool IsSerializable() const override {                              \
        return true;                                                    \
    }
}
