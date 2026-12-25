#include "event_bundle.h"
#include "events.h"
#include "scheduler_queue.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/system/event.h>

#include <array>
#include <thread>

#if defined(_unix_) && !defined(NDEBUG)
#include <cerrno>
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace NActors;

namespace {
    struct alignas(64) TEvTracked : TEventLocal<TEvTracked, 1> {
        std::atomic<unsigned>& Destroyed;

        explicit TEvTracked(std::atomic<unsigned>& destroyed)
            : Destroyed(destroyed)
        {}

        ~TEvTracked() override {
            ++Destroyed;
        }
    };

    struct TEvThrowing : TEventLocal<TEvThrowing, 2> {
        unsigned& Destroyed;

        TEvThrowing(unsigned& destroyed, bool throwOnConstruction)
            : Destroyed(destroyed)
        {
            if (throwOnConstruction) {
                ythrow yexception() << "payload construction failed";
            }
        }

        ~TEvThrowing() override {
            ++Destroyed;
        }

        ui32 Type() const override {
            ythrow yexception() << "handle construction failed";
        }
    };
}

Y_UNIT_TEST_SUITE(EventBundle) {
    Y_UNIT_TEST(AlignmentAndTypedHandleOwnership) {
        std::atomic<unsigned> destroyed = 0;
        auto event = MakeBundled<TEvTracked>({.Recipient = {}}, destroyed);
        auto typed = IEventHandle::Downcast<TEvTracked>(TAutoPtr<IEventHandle>(event.release()));
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(typed->Get()) % alignof(TEvTracked), 0);
        typed.Reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);

        std::unique_ptr<IEventBase> standalone = std::make_unique<TEvTracked>(destroyed);
        standalone.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 2);
    }

    Y_UNIT_TEST(NonLocalPayloadUsesSeparateStorage) {
        struct TEvWire final : TEventBase<TEvWire, 6> {
            DEFINE_SIMPLE_NONLOCAL_EVENT(TEvWire, "wire")
        };
        auto* payload = NewEvent<TEvWire>();
        auto event = IEventHandle::MakeUnique(TActorId{}, TActorId{}, payload);
        UNIT_ASSERT_VALUES_EQUAL(event->Get<TEvWire>(), payload);
        auto detached = event->ReleaseBase();
        event.reset();
        UNIT_ASSERT(detached->IsSerializable());
    }

    Y_UNIT_TEST(ExplicitLocalAllocationSurvivesRewrapping) {
        std::atomic<unsigned> destroyed = 0;
        IEventBase* payload = NewEvent<TEvTracked>(destroyed);
        auto first = IEventHandle::MakeUnique(TActorId{}, TActorId{}, payload, 0, 37);
        UNIT_ASSERT_VALUES_EQUAL(first->GetBase(), payload);
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, 37);
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(first.get()) + sizeof(IEventHandle),
            reinterpret_cast<uintptr_t>(payload));
        auto second = IEventHandle::MakeUnique(TActorId{}, TActorId{}, first->ReleaseBase().Release());
        UNIT_ASSERT_VALUES_EQUAL(second->GetBase(), payload);
        std::thread consumer([&] { second.reset(); });
        first.reset();
        consumer.join();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(LegacyFactoriesPreserveBundledOwnership) {
        std::atomic<unsigned> destroyed = 0;
        auto* payload = NewEvent<TEvTracked>(destroyed);
        std::unique_ptr<IEventHandle> first(IEventHandle::Create({}, {}, payload, 0, 37));
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, 37);
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(first.get()) + sizeof(IEventHandle),
            reinterpret_cast<uintptr_t>(payload));
        auto second = IEventHandle::CreateUnique(TActorId{}, TActorId{}, first->ReleaseBase().Release());
        first.reset();
        UNIT_ASSERT_VALUES_EQUAL(second->GetBase(), payload);
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 0);
        second.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(LegacyEnvelopeOwnsExplicitPayload) {
        std::atomic<unsigned> destroyed = 0;
        {
            IEventHandle envelope({}, {}, NewEvent<TEvTracked>(destroyed));
            UNIT_ASSERT(envelope.Get<TEvTracked>());
        }
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(HandleConstructionFailureReleasesOrdinaryPayload) {
        unsigned failed = 0;
        UNIT_ASSERT_EXCEPTION(IEventHandle::MakeUnique(TActorId{}, TActorId{}, new TEvThrowing(failed, false)), yexception);
        UNIT_ASSERT_VALUES_EQUAL(failed, 1);
    }

    Y_UNIT_TEST(HandleConstructionFailureReleasesReservedPayload) {
        unsigned destroyed = 0;
        UNIT_ASSERT_EXCEPTION(IEventHandle::MakeUnique(TActorId{}, TActorId{}, NewEvent<TEvThrowing>(destroyed, false)), yexception);
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 1);
    }

    Y_UNIT_TEST(PlainNewHasNoReservedEnvelope) {
        std::atomic<unsigned> destroyed = 0;
        auto event = IEventHandle::MakeUnique(TActorId{}, TActorId{}, new TEvTracked(destroyed));
        auto payload = event->ReleaseBase();
        event.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 0);
        payload.Reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(UniqueOwnerTransfersPayloadToReservedHandle) {
        std::atomic<unsigned> destroyed = 0;
        auto event = MakeEventUnique<TEvTracked>(destroyed);
        auto handle = IEventHandle::MakeUnique(TActorId{}, TActorId{}, event.release());
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(handle.get()) + sizeof(IEventHandle),
            reinterpret_cast<uintptr_t>(handle->GetBase()));
        handle.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(DerivedOveralignedPayloadKeepsItsDynamicType) {
        struct TOtherBase {
            virtual ~TOtherBase() = default;
            ui64 Padding = 0;
        };
        struct alignas(128) TDerived final : TOtherBase, TEvTracked {
            using TEvTracked::TEvTracked;
            ~TDerived() override { ++Destroyed; }
        };
        std::atomic<unsigned> destroyed = 0;
        {
            std::unique_ptr<IEventBase> standalone = std::make_unique<TDerived>(destroyed);
        }
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 2);
        auto handle = MakeBundled<TDerived>({.Recipient = {}}, destroyed);
        auto payload = handle->ReleaseBase();
        handle.reset();
        auto* derived = dynamic_cast<TDerived*>(payload.Get());
        UNIT_ASSERT(derived);
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(derived) % alignof(TDerived), 0);
        payload.Reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 4);
    }

    Y_UNIT_TEST(ReleasedPayloadOutlivesHandleOrDiesFirst) {
        std::atomic<unsigned> destroyed = 0;
        auto event = MakeBundled<TEvTracked>({.Recipient = {}}, destroyed);
        auto* payload = event->Get<TEvTracked>();
        auto released = event->Release<TEvTracked>();
        UNIT_ASSERT_VALUES_EQUAL(released.Get(), payload);
        event.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 0);
        released.Reset();

        event = MakeBundled<TEvTracked>({.Recipient = {}}, destroyed);
        auto base = event->ReleaseBase();
        base.Reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 2);
        event.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 2);
    }

    Y_UNIT_TEST(PayloadsAndHandlesOutliveTheProducerThread) {
        struct TEvSmall : TEventLocal<TEvSmall, 5> {
            unsigned& Destroyed;
            explicit TEvSmall(unsigned& destroyed) : Destroyed(destroyed) {}
            ~TEvSmall() override { ++Destroyed; }
        };
        unsigned destroyed = 0;
        std::array<std::unique_ptr<IEventHandle>, 128> handles;
        std::array<std::unique_ptr<IEventBase>, 128> payloads;
        std::thread producer([&] {
            for (size_t i = 0; i < handles.size(); ++i) {
                handles[i] = MakeBundled<TEvSmall>({.Recipient = {}}, destroyed);
                if (i % 2) {
                    payloads[i].reset(handles[i]->ReleaseBase().Release());
                }
            }
        });
        producer.join();
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 0);
        for (auto& handle : handles) {
            handle.reset();
        }
        UNIT_ASSERT_VALUES_EQUAL(destroyed, handles.size() / 2);
        for (auto& payload : payloads) {
            payload.reset();
        }
        UNIT_ASSERT_VALUES_EQUAL(destroyed, handles.size());
    }

    Y_UNIT_TEST(ForwardMovesPayloadAndCopiesEnvelope) {
        std::atomic<unsigned> destroyed = 0;
        const TActorId original(1, "original");
        const TActorId recipient(1, "recipient");
        const TActorId sender(1, "sender");
        auto event = MakeBundled<TEvTracked>({
            .Recipient = original,
            .Sender = sender,
            .Flags = IEventHandle::FlagTrackDelivery,
            .Cookie = 17,
        }, destroyed);
        auto* payload = event->Get<TEvTracked>();
        auto forwarded = event->Forward(recipient);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Recipient, recipient);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Sender, sender);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Flags & ~IEventHandle::FlagDebugTrackReceive,
            static_cast<IEventHandle::TEventFlags>(IEventHandle::FlagTrackDelivery));
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Cookie, 17);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Get<TEvTracked>(), payload);
        event.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 0);
        forwarded.Reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(NondeliveryTransfersBundledPayloadToFallback) {
        std::atomic<unsigned> destroyed = 0;
        const TActorId original(1, "original");
        const TActorId fallback(1, "fallback");
        auto event = MakeBundled<TEvTracked>({
            .Recipient = original,
            .Flags = IEventHandle::FlagForwardOnNondelivery,
            .Cookie = 42,
            .ForwardOnNondelivery = &fallback,
        }, destroyed);
        auto* payload = event->Get<TEvTracked>();
        auto forwarded = IEventHandle::ForwardOnNondelivery(std::move(event), TEvents::TEvUndelivered::ReasonActorUnknown);
        event.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 0);
        UNIT_ASSERT(forwarded);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Recipient, fallback);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->GetForwardOnNondeliveryRecipient(), original);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Cookie, 42);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Get<TEvTracked>(), payload);
        forwarded.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(ConstructionFailures) {
        unsigned destroyed = 0;
        UNIT_ASSERT_EXCEPTION(MakeBundled<TEvThrowing>({.Recipient = {}}, destroyed, true), yexception);
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 0);
        UNIT_ASSERT_EXCEPTION(MakeBundledWithCookie<TEvThrowing>({.Recipient = {}}, destroyed, false), yexception);
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 1);
        UNIT_ASSERT_EXCEPTION(std::make_unique<TEvThrowing>(destroyed, true), yexception);
        UNIT_ASSERT_VALUES_EQUAL(destroyed, 1);
    }

    Y_UNIT_TEST(SchedulerDeliversArmedCookie) {
        std::atomic<unsigned> destroyed = 0;
        auto event = MakeBundledWithCookie<TEvTracked>({.Recipient = {}}, destroyed);
        NSchedulerQueue::TQueueType queue;
        queue.Writer.Push(1, event.Event.release(), event.SchedulerCookie.Release());
        auto* entry = queue.Reader.Pop();
        UNIT_ASSERT(entry);
        UNIT_ASSERT(entry->Cookie->Detach());
        std::unique_ptr<IEventHandle> delivered(entry->Ev);
        UNIT_ASSERT(!event.OwnerCookie.Detach());
        delivered.reset();
        UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
    }

    Y_UNIT_TEST(CancellationAndSchedulerDrain) {
        for (bool cancel : {false, true}) {
            std::atomic<unsigned> destroyed = 0;
            auto event = MakeBundledWithCookie<TEvTracked>({.Recipient = {}}, destroyed);
            {
                NSchedulerQueue::TQueueType queue;
                queue.Writer.Push(1, event.Event.release(), event.SchedulerCookie.Release());
                UNIT_ASSERT(event.OwnerCookie.Get()->IsArmed());
                if (cancel) {
                    UNIT_ASSERT(event.OwnerCookie.Detach());
                    auto* entry = queue.Reader.Pop();
                    UNIT_ASSERT(entry);
                    UNIT_ASSERT(!entry->Cookie->Detach());
                    delete entry->Ev;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
            if (!cancel) {
                UNIT_ASSERT(!event.OwnerCookie.Get()->IsArmed());
                UNIT_ASSERT(!event.OwnerCookie.Detach());
            }
        }
    }

    Y_UNIT_TEST(IndependentSlotsCanBeDestroyedConcurrently) {
        for (unsigned i = 0; i < 40; ++i) {
            std::atomic<unsigned> destroyed = 0;
            auto event = MakeBundledWithCookie<TEvTracked>({.Recipient = {}}, destroyed);
            auto payload = event.Event->Release<TEvTracked>();
            TManualEvent start;
            bool ownerWon = false;
            bool schedulerWon = false;
            std::thread owner([&] {
                start.WaitI();
                ownerWon = event.OwnerCookie.Detach();
            });
            std::thread scheduler([&] {
                start.WaitI();
                schedulerWon = event.SchedulerCookie.Detach();
                event.Event.reset();
            });
            start.Signal();
            payload.Reset();
            owner.join();
            scheduler.join();
            UNIT_ASSERT(ownerWon != schedulerWon);
            UNIT_ASSERT_VALUES_EQUAL(destroyed.load(), 1);
        }
    }

#if defined(_unix_) && !defined(NDEBUG)
    Y_UNIT_TEST(RejectsRepeatReleaseOfEverySlot) {
        using TAllocation = NEventBundle::TAllocation;
        for (auto slot : {TAllocation::Handle, TAllocation::Event, TAllocation::Cookie}) {
            const pid_t child = fork();
            UNIT_ASSERT(child >= 0);
            if (child == 0) {
                auto* allocation = TAllocation::Allocate(1, alignof(TAllocation));
                allocation->AddBeforePublish(TAllocation::Handle);
                allocation->AddBeforePublish(TAllocation::Cookie);
                allocation->Release(slot);
                allocation->Release(slot);
                _exit(0);
            }

            int status = 0;
            pid_t waited;
            do {
                waited = waitpid(child, &status, 0);
            } while (waited < 0 && errno == EINTR);
            UNIT_ASSERT_VALUES_EQUAL(waited, child);
            UNIT_ASSERT(WIFSIGNALED(status));
            UNIT_ASSERT_VALUES_EQUAL(WTERMSIG(status), SIGABRT);
        }
    }
#endif
}
