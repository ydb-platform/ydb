#include "http.h"
#include "http_proxy.h"

#include <ydb/library/actors/core/scheduler_cookie.h>
#include <ydb/library/actors/interconnect/poller/poller_actor.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/string/cast.h>

namespace {

using namespace NActors;
using namespace NHttp;
using TEv = TEvHttpProxy;

constexpr ui64 CookieA = 0xFEDCBA9876543210ULL;
constexpr ui64 CookieB = 0x0123456789ABCDEFULL;
const TDuration WaitBudget = TDuration::Seconds(10);

template <class TEvent>
auto Receive(TTestActorRuntimeBase& runtime, TActorId edge) {
    auto event = runtime.GrabEdgeEvent<TEvent>(edge, WaitBudget);
    UNIT_ASSERT_C(event, "Missing event " << TEvent::EventType << " for " << edge);
    return event;
}

struct TSocketFixture {
    TTestActorRuntimeBase Runtime{1, false};
    TPortManager Ports;
    TIpPort Port = Ports.GetTcpPort();
    TActorId Proxy;
    TActorId Server;
    TActorId Caller;

    TSocketFixture() {
        Runtime.Initialize();
        Runtime.SetScheduledEventFilter([](auto&, auto&, TDuration, TInstant&) { return false; });
        // Socket I/O uses the real poller; tests advance time and deliver timers explicitly.
        Runtime.SetScheduledEventsSelectorFunc([](auto&, auto&, auto&) {});
        Proxy = Runtime.Register(CreateHttpProxy());
        Server = Runtime.AllocateEdgeActor();
        Caller = Runtime.AllocateEdgeActor();
        Runtime.Send(new IEventHandle(Proxy, Server, new TEv::TEvAddListeningPort(Port)), 0, true);
        Receive<TEv::TEvConfirmListen>(Runtime, Server);
        Runtime.Send(new IEventHandle(Proxy, Server, new TEv::TEvRegisterHandler("/reuse", Server)), 0, true);
    }

    THttpOutgoingRequestPtr Request(TStringBuf tag) {
        auto request = THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(Port) + "/reuse");
        request->Set("X-Test-Request", tag);
        return request;
    }

    void SendRequest(THttpOutgoingRequestPtr request, ui64 cookie, TDuration timeout = TDuration::Zero()) {
        auto* event = new TEv::TEvHttpOutgoingRequest(request);
        event->AllowConnectionReuse = true;
        event->Timeout = timeout;
        Runtime.Send(new IEventHandle(Proxy, Caller, event, 0, cookie), 0, true);
    }

    void Reply(const TEv::TEvHttpIncomingRequest::TPtr& incoming, TStringBuf body) {
        Runtime.Send(new IEventHandle(incoming->Sender, Server,
            new TEv::TEvHttpOutgoingResponse(incoming->Get()->Request->CreateResponseOK(body, "text/plain"))), 0, true);
    }

    TActorId ExpectResponse(THttpOutgoingRequestPtr request, TStringBuf body) {
        auto response = Receive<TEv::TEvHttpIncomingResponse>(Runtime, Caller);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Request.Get(), request.Get());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Error, "");
        UNIT_ASSERT(response->Get()->Response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Response->Status, "200");
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Response->Body, body);
        // Stable does not yet echo the outgoing request cookie in HTTP responses.
        return response->Sender;
    }
};

struct TConnectionTimeoutFixture : TSocketFixture {
    const TActorId Control = Runtime.AllocateEdgeActor();
    TScheduledEventsList Timers;

    void Barrier(TActorId actor) {
        Runtime.Send(new IEventHandle(TEvents::TSystem::CheckActorLiveness,
            TEvents::TEvCheckActorLiveness::RequestFlags, actor, Control, nullptr, 0), 0, true);
        Receive<TEvents::TEvActorAlive>(Runtime, Control);
    }

    TActorId CompleteRequest(TStringBuf tag, TDuration timeout = TDuration::Zero()) {
        // Process the preceding connection-available notification before trying to reuse it.
        Barrier(Proxy);
        auto request = Request(tag);
        SendRequest(request, CookieA, timeout);
        auto incoming = Receive<TEv::TEvHttpIncomingRequest>(Runtime, Server);
        Reply(incoming, "ok");
        return ExpectResponse(request, "ok");
    }

    const TScheduledEventQueueItem& ActiveTimer(TActorId connection) {
        auto scheduled = Runtime.CaptureScheduledEvents();
        Timers.merge(scheduled);
        const TScheduledEventQueueItem* active = nullptr;
        for (const auto& timer : Timers) {
            if (!timer.Event || timer.Event->GetRecipientRewrite() != connection ||
                timer.Event->GetTypeRewrite() != TEvents::TEvWakeup::EventType) {
                continue;
            }
            if (timer.Cookie->Get() && !timer.Cookie->Get()->IsArmed()) {
                continue;
            }
            UNIT_ASSERT_C(!active, "Multiple active connection timers");
            active = &timer;
        }
        UNIT_ASSERT_C(active, "Missing active connection timer");
        return *active;
    }

    TAutoPtr<IEventHandle> TakeTimer(TActorId connection) {
        const auto& timer = ActiveTimer(connection);
        if (timer.Cookie->Get()) {
            // The scheduler releases its cookie before delivering the event to the mailbox.
            UNIT_ASSERT(timer.Cookie->Detach());
        }
        return timer.Event;
    }

    auto IgnoreSocketEvents(TActorId connection) {
        return Runtime.AddObserver<TEvPollerReady>([connection](TEvPollerReady::TPtr& event) {
            if (event->GetRecipientRewrite() == connection) {
                event.Reset();
            }
        });
    }
};

} // namespace

Y_UNIT_TEST_SUITE(THttpProxyConnectionReuse) {
    Y_UNIT_TEST(UnavailablePooledConnectionRetriesRequestWithOriginalCookie) {
        TSocketFixture f;
        auto request = f.Request("retry-after-nondelivery");
        const TActorId missingConnection(0, TStringBuf("closed-http"));
        ui32 proxyDeliveries = 0;
        auto observer = f.Runtime.AddObserver<TEv::TEvHttpOutgoingRequest>([&](TEv::TEvHttpOutgoingRequest::TPtr& event) {
            if (event->GetRecipientRewrite() == f.Proxy && event->Get()->Request.Get() == request.Get()) {
                ++proxyDeliveries;
                UNIT_ASSERT_VALUES_EQUAL(event->Sender, f.Caller);
                UNIT_ASSERT_VALUES_EQUAL(event->Cookie, CookieB);
            }
        });
        // The connection disappeared before the proxy processed its closed notification.
        f.Runtime.Send(new IEventHandle(f.Proxy, f.Caller,
            new TEv::TEvHttpOutgoingConnectionAvailable(missingConnection, request->GetDestination())), 0, true);

        f.SendRequest(request, CookieB);
        auto incoming = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        UNIT_ASSERT_VALUES_EQUAL(THeaders(incoming->Get()->Request->Headers).Get("X-Test-Request"), "retry-after-nondelivery");
        f.Reply(incoming, "retried");
        const auto connection = f.ExpectResponse(request, "retried");
        UNIT_ASSERT_VALUES_UNEQUAL(connection, missingConnection);
        UNIT_ASSERT_VALUES_EQUAL(proxyDeliveries, 2);
    }

    Y_UNIT_TEST(ReusedConnectionKeepsOnlyOneActiveTimeout) {
        TConnectionTimeoutFixture f;
        const auto connection = f.CompleteRequest("first");
        f.ActiveTimer(connection);
        for (size_t i = 0; i < 10; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.CompleteRequest("reuse"), connection);
            f.ActiveTimer(connection);
        }
    }

    Y_UNIT_TEST(ReusedConnectionIgnoresAlreadyDeliveredOldTimeout) {
        TConnectionTimeoutFixture f;
        const auto connection = f.CompleteRequest("first");
        auto stale = f.TakeTimer(connection);
        UNIT_ASSERT_VALUES_EQUAL(f.CompleteRequest("reuse"), connection);
        const auto generation = f.ActiveTimer(connection).Event->Get<TEvents::TEvWakeup>()->Tag;

        f.Runtime.Send(stale, 0, true);
        f.Barrier(connection);
        UNIT_ASSERT_VALUES_EQUAL(f.ActiveTimer(connection).Event->Get<TEvents::TEvWakeup>()->Tag, generation);
    }

    Y_UNIT_TEST(ReusedConnectionAppliesShorterRequestTimeout) {
        TConnectionTimeoutFixture f;
        const auto connection = f.CompleteRequest("first");
        f.Barrier(f.Proxy);
        auto request = f.Request("short-timeout");
        const auto startedAt = f.Runtime.GetCurrentTime();
        f.SendRequest(request, CookieB, TDuration::Seconds(5));
        Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        f.Barrier(connection);
        const auto deadline = f.ActiveTimer(connection).Deadline;
        // Unlike main, the stable runtime has no switch to freeze simulated time during socket I/O.
        UNIT_ASSERT(deadline >= startedAt + TDuration::Seconds(5));
        UNIT_ASSERT(deadline <= f.Runtime.GetCurrentTime() + TDuration::Seconds(5));

        auto observer = f.IgnoreSocketEvents(connection);
        f.Runtime.UpdateCurrentTime(deadline);
        f.Runtime.Send(f.TakeTimer(connection), 0, true);
        auto response = Receive<TEv::TEvHttpIncomingResponse>(f.Runtime, f.Caller);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Request.Get(), request.Get());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Error, "Connection timed out");
    }

    Y_UNIT_TEST(ReusedConnectionClosesAfterIdleTimeout) {
        for (const auto timeout : {TDuration::Seconds(5), TDuration::Hours(1)}) {
            TConnectionTimeoutFixture f;
            const auto connection = f.CompleteRequest("first");
            const auto startedAt = f.Runtime.GetCurrentTime();
            UNIT_ASSERT_VALUES_EQUAL(f.CompleteRequest("reuse", timeout), connection);
            const auto idleDeadline = f.ActiveTimer(connection).Deadline;
            UNIT_ASSERT(idleDeadline >= startedAt + TDuration::Seconds(60));
            UNIT_ASSERT(idleDeadline <= f.Runtime.GetCurrentTime() + TDuration::Seconds(60));
            auto observer = f.IgnoreSocketEvents(connection);

            f.Runtime.UpdateCurrentTime(idleDeadline - TDuration::Seconds(1));
            f.Barrier(connection);
            UNIT_ASSERT_VALUES_EQUAL(f.ActiveTimer(connection).Deadline, idleDeadline);

            f.Runtime.UpdateCurrentTime(idleDeadline);
            f.Runtime.Send(f.TakeTimer(connection), 0, true);
            f.Runtime.Send(new IEventHandle(TEvents::TSystem::CheckActorLiveness,
                TEvents::TEvCheckActorLiveness::RequestFlags, connection, f.Control, nullptr, 0), 0, true);
            Receive<TEvents::TEvActorDead>(f.Runtime, f.Control);
        }
    }
}
