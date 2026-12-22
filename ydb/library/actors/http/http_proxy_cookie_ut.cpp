#include "http.h"
#include "http_proxy.h"
#include "http_cache.h"

#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/scheduler_cookie.h>
#include <ydb/library/actors/interconnect/poller/poller_actor.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/testing/unittest/registar.h>

#include <array>

namespace {

using namespace NActors;
using namespace NHttp;
using TEv = TEvHttpProxy;

constexpr ui64 CookieA = 0xFEDCBA9876543210ULL;
constexpr ui64 CookieB = 0x0123456789ABCDEFULL;
constexpr ui64 BackendCookie = 0xA55AA55A11223344ULL;
const TDuration WaitBudget = TDuration::Seconds(10);

enum class EProtocol { Http1, Http2 };
enum class EBackendResult { Success, Error };

template <class TEvent>
auto Receive(TTestActorRuntimeBase& runtime, TActorId edge) {
    auto event = runtime.GrabEdgeEvent<TEvent>(edge, WaitBudget);
    UNIT_ASSERT_C(event, "Missing event " << TEvent::EventType << " for " << edge);
    return event;
}

// Check the complete response family, so an unexpected event cannot be skipped.
template <class TEvent>
TEvent* ReceiveReply(TTestActorRuntimeBase& runtime, TActorId caller, TAutoPtr<IEventHandle>& handle) {
    runtime.GrabEdgeEvents<TEv::TEvHttpIncomingResponse, TEv::TEvHttpIncompleteIncomingResponse,
        TEv::TEvHttpIncomingDataChunk>(handle, WaitBudget);
    UNIT_ASSERT_C(handle, "Missing HTTP reply for " << caller);
    UNIT_ASSERT_VALUES_EQUAL(handle->GetRecipientRewrite(), caller);
    UNIT_ASSERT_VALUES_EQUAL(handle->GetTypeRewrite(), TEvent::EventType);
    return handle->Get<TEvent>();
}

void AssertResponse(const TEv::TEvHttpIncomingResponse& response, THttpOutgoingRequestPtr request, TStringBuf body) {
    UNIT_ASSERT_VALUES_EQUAL(response.Request.Get(), request.Get());
    UNIT_ASSERT_VALUES_EQUAL(response.Error, "");
    UNIT_ASSERT(response.Response);
    UNIT_ASSERT_VALUES_EQUAL(response.Response->Status, "200");
    UNIT_ASSERT_VALUES_EQUAL(response.Response->Body, body);
}

struct TSocketFixture {
    TTestActorRuntimeBase Runtime;
    TPortManager Ports;
    TIpPort Port = Ports.GetTcpPort();
    TActorId Proxy;
    TActorId Server;
    TActorId Caller;
    EProtocol Protocol;

    explicit TSocketFixture(EProtocol protocol, bool useRealThreads = true)
        : Runtime(1, useRealThreads)
        , Protocol(protocol)
    {
        if (!useRealThreads) {
            // Let the socket poller make progress without advancing simulated time.
            Runtime.SetFastSimulatedTime(false);
        }
        Runtime.Initialize();
        Proxy = Runtime.Register(CreateHttpProxy());
        Server = Runtime.AllocateEdgeActor();
        Caller = Runtime.AllocateEdgeActor();
        auto* listen = NActors::NewEvent<TEv::TEvAddListeningPort>(Port);
        listen->AllowHttp2 = protocol == EProtocol::Http2;
        Runtime.Send(IEventHandle::Create(Proxy, Server, listen), 0, true);
        Receive<TEv::TEvConfirmListen>(Runtime, Server);
        Runtime.Send(IEventHandle::Create(Proxy, Server, NActors::NewEvent<TEv::TEvRegisterHandler>("/cookie", Server)), 0, true);
    }

    THttpOutgoingRequestPtr Request(TStringBuf tag) {
        auto request = THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(Port) + "/cookie");
        request->Set("X-Test-Request", tag);
        return request;
    }

    TEv::TEvHttpOutgoingRequest* RequestEvent(THttpOutgoingRequestPtr request) {
        auto* event = NActors::NewEvent<TEv::TEvHttpOutgoingRequest>(request);
        event->UseHttp2 = Protocol == EProtocol::Http2;
        event->AllowConnectionReuse = true;
        return event;
    }

    void SendRequest(TActorId destination, THttpOutgoingRequestPtr request, ui64 cookie, TDuration timeout = TDuration::Zero()) {
        auto* event = RequestEvent(request);
        event->Timeout = timeout;
        // Exercise the legacy omitted-cookie constructor as well.
        Runtime.Send(cookie ? IEventHandle::Create(destination, Caller, event, 0, cookie)
                            : IEventHandle::Create(destination, Caller, event), 0, true);
    }

    void Reply(const TEv::TEvHttpIncomingRequest::TPtr& incoming, TStringBuf body) {
        Runtime.Send(IEventHandle::Create(incoming->Sender, Server,
            NActors::NewEvent<TEv::TEvHttpOutgoingResponse>(incoming->Get()->Request->CreateResponseOK(body, "text/plain"))), 0, true);
    }

    TActorId ExpectResponse(THttpOutgoingRequestPtr request, ui64 cookie, TStringBuf body) {
        TAutoPtr<IEventHandle> handle;
        const auto* response = ReceiveReply<TEv::TEvHttpIncomingResponse>(Runtime, Caller, handle);
        AssertResponse(*response, request, body);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, cookie);
        return handle->Sender;
    }
};

struct TConnectionTimeoutFixture : TSocketFixture {
    const TActorId Control;
    TScheduledEventsList Timers;

    TConnectionTimeoutFixture()
        : TSocketFixture(EProtocol::Http1, false)
        , Control(Runtime.AllocateEdgeActor())
    {
        Runtime.SetScheduledEventFilter([](auto&, auto&, TDuration, TInstant&) { return false; });
        // Tests explicitly advance time and deliver timers; socket I/O still uses the real poller.
        Runtime.SetScheduledEventsSelectorFunc([](auto&, auto&, auto&) {});
    }

    void Barrier(TActorId actor) {
        Runtime.Send(IEventHandle::Create(TEvents::TSystem::CheckActorLiveness,
            TEvents::TEvCheckActorLiveness::RequestFlags, actor, Control, nullptr, 0), 0, true);
        Receive<TEvents::TEvActorAlive>(Runtime, Control);
    }

    TActorId CompleteRequest(TStringBuf tag, TDuration timeout = TDuration::Zero()) {
        // Ensure the proxy has processed the preceding connection-available notification.
        Barrier(Proxy);
        auto request = Request(tag);
        SendRequest(Proxy, request, CookieA, timeout);
        auto incoming = Receive<TEv::TEvHttpIncomingRequest>(Runtime, Server);
        Reply(incoming, "ok");
        return ExpectResponse(request, CookieA, "ok");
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
            // Model the scheduler releasing its cookie before delivery to the mailbox.
            UNIT_ASSERT(timer.Cookie->Detach());
        }
        return timer.Event;
    }

    auto IgnoreSocketEvents(TActorId connection) {
        return Runtime.AddObserver<NActors::TEvPollerReady>([connection](NActors::TEvPollerReady::TPtr& event) {
            if (event->GetRecipientRewrite() == connection) {
                event.Reset();
            }
        });
    }
};

struct TEvRunRequest : TEventLocal<TEvRunRequest, TEvents::ES_PRIVATE + 1> {
    THttpOutgoingRequestPtr Request;
    TDuration LocalTimeout;

    TEvRunRequest(THttpOutgoingRequestPtr request, TDuration localTimeout)
        : Request(std::move(request))
        , LocalTimeout(localTimeout)
    {}
};

class TCoroutineClient : public TActorBootstrapped<TCoroutineClient> {
public:
    TCoroutineClient(TActorId proxy, TActorId lateReplies)
        : Proxy(proxy)
        , LateReplies(lateReplies)
    {}

    void Bootstrap() {
        Become(&TCoroutineClient::StateWork);
    }

private:
    void Handle(TEvRunRequest::TPtr event) {
        auto reply = co_await WithTimeout(event->Get()->LocalTimeout, RequestOnce(event->Get()->Request));
        if (reply) {
            Send((*reply)->Forward(event->Sender));
        } else {
            Send(event->Sender, NActors::NewEvent<TEvents::TEvWakeup>(), 0, event->Cookie);
        }
        co_return;
    }

    async<TEv::TEvHttpIncomingResponse::TPtr> RequestOnce(THttpOutgoingRequestPtr request) {
        co_return co_await ActorRequest<TEv::TEvHttpIncomingResponse>(Proxy,
            NActors::NewEvent<TEv::TEvHttpOutgoingRequest>(request, TDuration::Seconds(30)));
    }

    void HandleLateReply(TEv::TEvHttpIncomingResponse::TPtr& event) {
        Send(event->Forward(LateReplies));
    }

    void Stop() {
        Become(&TCoroutineClient::StateDying);
        PassAway();
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvRunRequest, Handle);
            hFunc(TEv::TEvHttpIncomingResponse, HandleLateReply);
            cFunc(TEvents::TEvPoison::EventType, Stop);
        }
    }

    STFUNC(StateDying) {
        Y_UNUSED(ev);
    }

    const TActorId Proxy;
    const TActorId LateReplies;
};

TEv::TEvHttpIncomingResponse::TPtr ReceiveCoroutineReply(TTestActorRuntimeBase& runtime, TActorId caller) {
    auto handle = runtime.GrabEdgeEvent<IEventHandle>(caller, WaitBudget);
    UNIT_ASSERT_C(handle, "Missing coroutine result");
    UNIT_ASSERT_C(handle->GetTypeRewrite() == TEv::TEvHttpIncomingResponse::EventType,
        "ActorRequest local wait timed out without a cookie-correlated HTTP response");
    return static_cast<TEventHandle<TEv::TEvHttpIncomingResponse>*>(handle.Release());
}

void CheckCacheCookies(EBackendResult result) {
    TTestActorRuntimeBase runtime;
    runtime.Initialize();
    const auto backend = runtime.AllocateEdgeActor();
    const auto caller = runtime.AllocateEdgeActor();
    TCachePolicy policy;
    policy.TimeToExpire = TDuration::Minutes(60);
    policy.TimeToRefresh = TDuration::Minutes(30);
    const auto cache = runtime.Register(CreateOutgoingHttpCache(backend, [policy](const THttpRequest*) { return policy; }));
    const std::array<ui64, 3> cookies{CookieA, CookieB, 0};
    std::array<THttpOutgoingRequestPtr, 3> requests;
    for (size_t i = 0; i < requests.size(); ++i) {
        requests[i] = THttpOutgoingRequest::CreateRequestGet("http://example.com/cookie");
        auto* event = NActors::NewEvent<TEv::TEvHttpOutgoingRequest>(requests[i]);
        runtime.Send(cookies[i] ? IEventHandle::Create(cache, caller, event, 0, cookies[i])
                               : IEventHandle::Create(cache, caller, event), 0, true);
    }
    auto fetch = Receive<TEv::TEvHttpOutgoingRequest>(runtime, backend);
    const auto fetchRequest = fetch->Get()->Request;
    THttpIncomingResponsePtr backendResponse;
    TString error;
    if (result == EBackendResult::Success) {
        backendResponse = new THttpIncomingResponse(fetchRequest);
        const TString bytes = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 12\r\n\r\ncache-cookie";
        backendResponse->EnsureEnoughSpaceAvailable(bytes.size());
        memcpy(backendResponse->Pos(), bytes.data(), bytes.size());
        backendResponse->Advance(bytes.size());
        UNIT_ASSERT(backendResponse->IsDone());
    } else {
        error = "cookie-test backend failure";
    }
    runtime.Send(IEventHandle::Create(fetch->Sender, backend,
        NActors::NewEvent<TEv::TEvHttpIncomingResponse>(fetchRequest, backendResponse, error), 0, BackendCookie), 0, true);
    auto assertReply = [&](THttpOutgoingRequestPtr request, ui64 cookie, const TEv::TEvHttpIncomingResponse* response, const IEventHandle& handle) {
        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), request.Get());
        UNIT_ASSERT_VALUES_EQUAL(response->Error, error);
        if (result == EBackendResult::Success) {
            UNIT_ASSERT(response->Response);
            UNIT_ASSERT_VALUES_EQUAL(response->Response->GetRequest().Get(), request.Get());
            UNIT_ASSERT_VALUES_EQUAL(response->Response->Status, "200");
            UNIT_ASSERT_VALUES_EQUAL(response->Response->Body, "cache-cookie");
        } else {
            UNIT_ASSERT(!response->Response);
        }
        UNIT_ASSERT_VALUES_EQUAL(handle.Cookie, cookie);
    };
    std::array<bool, 3> seen{};
    for (size_t count = 0; count < requests.size(); ++count) {
        TAutoPtr<IEventHandle> handle;
        const auto* response = ReceiveReply<TEv::TEvHttpIncomingResponse>(runtime, caller, handle);
        size_t index = 0;
        while (index < requests.size() && requests[index].Get() != response->Request.Get()) {
            ++index;
        }
        UNIT_ASSERT(index < requests.size());
        UNIT_ASSERT(!seen[index]);
        seen[index] = true;
        assertReply(requests[index], cookies[index], response, *handle);
    }
    for (ui64 cookie : {CookieB, ui64(0)}) {
        auto request = THttpOutgoingRequest::CreateRequestGet("http://example.com/cookie");
        auto* event = NActors::NewEvent<TEv::TEvHttpOutgoingRequest>(request);
        runtime.Send(cookie ? IEventHandle::Create(cache, caller, event, 0, cookie)
                            : IEventHandle::Create(cache, caller, event), 0, true);
        TAutoPtr<IEventHandle> handle;
        const auto* response = ReceiveReply<TEv::TEvHttpIncomingResponse>(runtime, caller, handle);
        assertReply(request, cookie, response, *handle);
    }
}

}

Y_UNIT_TEST_SUITE(HttpProxyCookies) {
    Y_UNIT_TEST(ReusedConnectionEchoesCurrentRequestCookieIncludingZero) {
        TSocketFixture f(EProtocol::Http1);
        const std::array<ui64, 3> cookies{CookieA, CookieB, 0};
        const std::array<TStringBuf, 3> bodies{"first", "second", "third"};
        TActorId outgoingConnection, incomingConnection;
        for (size_t i = 0; i < cookies.size(); ++i) {
            auto request = f.Request("same");
            f.SendRequest(f.Proxy, request, cookies[i]);
            auto incoming = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
            if (i == 0) {
                incomingConnection = incoming->Sender;
            }
            UNIT_ASSERT_VALUES_EQUAL(incoming->Sender, incomingConnection);
            f.Reply(incoming, bodies[i]);
            const auto sender = f.ExpectResponse(request, cookies[i], bodies[i]);
            if (i == 0) {
                outgoingConnection = sender;
            }
            UNIT_ASSERT_VALUES_EQUAL(sender, outgoingConnection);
            if (i != 2) {
                // The actor's preceding turn enqueues connection availability before this barrier.
                const auto control = f.Runtime.AllocateEdgeActor();
                f.Runtime.Send(IEventHandle::Create(TEvents::TSystem::CheckActorLiveness,
                    TEvents::TEvCheckActorLiveness::RequestFlags, sender, control, nullptr, 0), 0, true);
                Receive<TEvents::TEvActorAlive>(f.Runtime, control);
            }
        }
    }

    Y_UNIT_TEST(UnavailablePooledConnectionRetriesRequestWithOriginalCookie) {
        TSocketFixture f(EProtocol::Http1);
        auto request = f.Request("retry-after-nondelivery");
        const TActorId missingConnection(0, TStringBuf("closed-http"));
        // Model a connection that has gone away before the proxy processes its closed notification.
        f.Runtime.Send(IEventHandle::Create(f.Proxy, f.Caller,
            NActors::NewEvent<TEv::TEvHttpOutgoingConnectionAvailable>(missingConnection, request->GetDestination())), 0, true);

        f.SendRequest(f.Proxy, request, CookieB);
        auto incoming = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        UNIT_ASSERT_VALUES_EQUAL(THeaders(incoming->Get()->Request->Headers).Get("X-Test-Request"), "retry-after-nondelivery");
        f.Reply(incoming, "retried");
        const auto connection = f.ExpectResponse(request, CookieB, "retried");
        UNIT_ASSERT_VALUES_UNEQUAL(connection, missingConnection);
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
        f.SendRequest(f.Proxy, request, CookieB, TDuration::Seconds(5));
        Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        f.Barrier(connection);
        const auto& timer = f.ActiveTimer(connection);
        UNIT_ASSERT_VALUES_EQUAL(timer.Deadline, f.Runtime.GetCurrentTime() + TDuration::Seconds(5));

        auto observer = f.IgnoreSocketEvents(connection);
        f.Runtime.AdvanceCurrentTime(TDuration::Seconds(5));
        f.Runtime.Send(f.TakeTimer(connection), 0, true);
        TAutoPtr<IEventHandle> handle;
        const auto* response = ReceiveReply<TEv::TEvHttpIncomingResponse>(f.Runtime, f.Caller, handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), request.Get());
        UNIT_ASSERT_VALUES_EQUAL(response->Error, "Connection timed out");
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, CookieB);
    }

    Y_UNIT_TEST(ReusedConnectionClosesAfterIdleTimeout) {
        for (const auto timeout : {TDuration::Seconds(5), TDuration::Hours(1)}) {
            TConnectionTimeoutFixture f;
            const auto connection = f.CompleteRequest("first");
            UNIT_ASSERT_VALUES_EQUAL(f.CompleteRequest("reuse", timeout), connection);
            const auto idleDeadline = f.Runtime.GetCurrentTime() + TDuration::Seconds(60);
            UNIT_ASSERT_VALUES_EQUAL(f.ActiveTimer(connection).Deadline, idleDeadline);
            auto observer = f.IgnoreSocketEvents(connection);

            f.Runtime.AdvanceCurrentTime(TDuration::Seconds(59));
            f.Barrier(connection);
            UNIT_ASSERT_VALUES_EQUAL(f.ActiveTimer(connection).Deadline, idleDeadline);

            f.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
            f.Runtime.Send(f.TakeTimer(connection), 0, true);
            f.Runtime.Send(IEventHandle::Create(TEvents::TSystem::CheckActorLiveness,
                TEvents::TEvCheckActorLiveness::RequestFlags, connection, f.Control, nullptr, 0), 0, true);
            Receive<TEvents::TEvActorDead>(f.Runtime, f.Control);
        }
    }

    Y_UNIT_TEST(ResolveFailureEchoesOutgoingRequestCookie) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();
        const auto owner = runtime.AllocateEdgeActor();
        const auto caller = runtime.AllocateEdgeActor();
        auto request = THttpOutgoingRequest::CreateRequestGet("http://example.com/cookie");
        TEv::TEvHttpOutgoingRequest::TPtr envelope = static_cast<TEventHandle<TEv::TEvHttpOutgoingRequest>*>(
            IEventHandle::Create(owner, caller, NActors::NewEvent<TEv::TEvHttpOutgoingRequest>(request), 0, CookieB));
        const auto connection = runtime.Register(CreateOutgoingConnectionActor(owner, envelope));
        auto resolve = Receive<TEv::TEvResolveHostRequest>(runtime, owner);
        UNIT_ASSERT_VALUES_EQUAL(resolve->Sender, connection);
        runtime.Send(IEventHandle::Create(resolve->Sender, owner,
            NActors::NewEvent<TEv::TEvResolveHostResponse>("cookie-test resolver failure")), 0, true);
        TAutoPtr<IEventHandle> handle;
        const auto* response = ReceiveReply<TEv::TEvHttpIncomingResponse>(runtime, caller, handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), request.Get());
        UNIT_ASSERT(!response->Response);
        UNIT_ASSERT_VALUES_EQUAL(response->Error, "cookie-test resolver failure");
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, CookieB);
        auto closed = Receive<TEv::TEvHttpOutgoingConnectionClosed>(runtime, owner);
        UNIT_ASSERT_VALUES_EQUAL(closed->Get()->ConnectionID, connection);
    }

    Y_UNIT_TEST(MultiplexedResponsesEchoPerRequestCookies) {
        TSocketFixture f(EProtocol::Http2);
        auto warmup = f.Request("warmup");
        f.SendRequest(f.Proxy, warmup, CookieA);
        auto incomingWarmup = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        f.Reply(incomingWarmup, "warmup");
        const auto connection = f.ExpectResponse(warmup, CookieA, "warmup");
        auto requestB = f.Request("b");
        auto legacy = f.Request("legacy");
        f.SendRequest(connection, requestB, CookieB);
        f.SendRequest(connection, legacy, 0);
        auto incomingB = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        auto incomingLegacy = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        UNIT_ASSERT_VALUES_EQUAL(THeaders(incomingB->Get()->Request->Headers).Get("X-Test-Request"), "b");
        UNIT_ASSERT_VALUES_EQUAL(THeaders(incomingLegacy->Get()->Request->Headers).Get("X-Test-Request"), "legacy");
        UNIT_ASSERT_VALUES_EQUAL(incomingB->Sender, incomingWarmup->Sender);
        UNIT_ASSERT_VALUES_EQUAL(incomingLegacy->Sender, incomingWarmup->Sender);
        f.Reply(incomingLegacy, "h2-zero");
        UNIT_ASSERT_VALUES_EQUAL(f.ExpectResponse(legacy, 0, "h2-zero"), connection);
        f.Reply(incomingB, "h2-b");
        UNIT_ASSERT_VALUES_EQUAL(f.ExpectResponse(requestB, CookieB, "h2-b"), connection);
        f.Runtime.Send(IEventHandle::Create(connection, f.Caller, new TEvents::TEvPoison()), 0, true);
    }

    Y_UNIT_TEST(ClosingConnectionEchoesEachPendingRequestCookie) {
        TSocketFixture f(EProtocol::Http2);
        const std::array<ui64, 3> cookies{CookieA, CookieB, 0};
        std::array<THttpOutgoingRequestPtr, 3> requests{f.Request("a"), f.Request("b"), f.Request("legacy")};
        TEv::TEvHttpOutgoingRequest::TPtr envelope = static_cast<TEventHandle<TEv::TEvHttpOutgoingRequest>*>(
            IEventHandle::Create(f.Proxy, f.Caller, f.RequestEvent(requests[0]), 0, CookieA));
        const auto connection = f.Runtime.Register(CreateOutgoingConnectionActor(f.Proxy, envelope));
        auto first = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        f.SendRequest(connection, requests[1], CookieB);
        f.SendRequest(connection, requests[2], 0);
        for (size_t count = 0; count < 2; ++count) {
            auto incoming = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
            UNIT_ASSERT_VALUES_EQUAL(incoming->Sender, first->Sender);
        }
        f.Runtime.Send(IEventHandle::Create(connection, f.Caller, new TEvents::TEvPoison()), 0, true);
        std::array<bool, 3> seen{};
        for (size_t count = 0; count < requests.size(); ++count) {
            TAutoPtr<IEventHandle> handle;
            const auto* response = ReceiveReply<TEv::TEvHttpIncomingResponse>(f.Runtime, f.Caller, handle);
            UNIT_ASSERT(!response->Response);
            UNIT_ASSERT_VALUES_EQUAL(response->Error, "Connection closed");
            size_t index = 0;
            while (index < requests.size() && requests[index].Get() != response->Request.Get()) {
                ++index;
            }
            UNIT_ASSERT(index < requests.size());
            UNIT_ASSERT(!seen[index]);
            seen[index] = true;
            UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, cookies[index]);
        }
    }

    Y_UNIT_TEST(CoroutineActorRequestsResumeWithTheirOwnResponses) {
        TSocketFixture f(EProtocol::Http1);
        const auto client = f.Runtime.Register(new TCoroutineClient(f.Proxy, f.Runtime.AllocateEdgeActor()));
        auto requestA = f.Request("coroutine-a");
        auto requestB = f.Request("coroutine-b");
        for (const auto& request : {requestA, requestB}) {
            f.Runtime.Send(IEventHandle::Create(client, f.Caller, NActors::NewEvent<TEvRunRequest>(request, TDuration::Seconds(5))), 0, true);
        }
        auto incomingA = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        auto incomingB = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        if (THeaders(incomingA->Get()->Request->Headers).Get("X-Test-Request") != "coroutine-a") {
            incomingA.Swap(incomingB);
        }
        UNIT_ASSERT_VALUES_EQUAL(THeaders(incomingA->Get()->Request->Headers).Get("X-Test-Request"), "coroutine-a");
        UNIT_ASSERT_VALUES_EQUAL(THeaders(incomingB->Get()->Request->Headers).Get("X-Test-Request"), "coroutine-b");
        f.Reply(incomingB, "coroutine-b-body");
        auto replyB = ReceiveCoroutineReply(f.Runtime, f.Caller);
        AssertResponse(*replyB->Get(), requestB, "coroutine-b-body");
        f.Reply(incomingA, "coroutine-a-body");
        auto replyA = ReceiveCoroutineReply(f.Runtime, f.Caller);
        AssertResponse(*replyA->Get(), requestA, "coroutine-a-body");
        UNIT_ASSERT(replyA->Cookie != 0);
        UNIT_ASSERT(replyB->Cookie != 0);
        UNIT_ASSERT(replyA->Cookie != replyB->Cookie);
        f.Runtime.Send(IEventHandle::Create(client, f.Caller, new TEvents::TEvPoison()), 0, true);
    }

    Y_UNIT_TEST(CoroutineDeadlineRetryIgnoresLateFirstResponse) {
        TSocketFixture f(EProtocol::Http1);
        const auto lateReplies = f.Runtime.AllocateEdgeActor();
        const auto client = f.Runtime.Register(new TCoroutineClient(f.Proxy, lateReplies));
        auto firstRequest = f.Request("deadline-first");
        auto retryRequest = f.Request("deadline-retry");
        f.Runtime.Send(IEventHandle::Create(client, f.Caller,
            NActors::NewEvent<TEvRunRequest>(firstRequest, TDuration::Seconds(1)), 0, CookieA), 0, true);
        auto first = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        UNIT_ASSERT_VALUES_EQUAL(THeaders(first->Get()->Request->Headers).Get("X-Test-Request"), "deadline-first");
        UNIT_ASSERT_VALUES_EQUAL(Receive<TEvents::TEvWakeup>(f.Runtime, f.Caller)->Cookie, CookieA);

        f.Runtime.Send(IEventHandle::Create(client, f.Caller,
            NActors::NewEvent<TEvRunRequest>(retryRequest, TDuration::Seconds(5))), 0, true);
        // Actual server arrival proves ActorRequest sent the retry; the client
        // cannot process an old reply until that same handler turn suspends.
        auto retry = Receive<TEv::TEvHttpIncomingRequest>(f.Runtime, f.Server);
        UNIT_ASSERT_VALUES_EQUAL(THeaders(retry->Get()->Request->Headers).Get("X-Test-Request"), "deadline-retry");
        f.Reply(first, "late-first-body");
        auto late = Receive<TEv::TEvHttpIncomingResponse>(f.Runtime, lateReplies);
        AssertResponse(*late->Get(), firstRequest, "late-first-body");
        f.Reply(retry, "retry-success-body");
        auto reply = ReceiveCoroutineReply(f.Runtime, f.Caller);
        AssertResponse(*reply->Get(), retryRequest, "retry-success-body");
        UNIT_ASSERT(late->Cookie != 0);
        UNIT_ASSERT(reply->Cookie != 0);
        UNIT_ASSERT(late->Cookie != reply->Cookie);
        f.Runtime.Send(IEventHandle::Create(client, f.Caller, new TEvents::TEvPoison()), 0, true);
    }

    Y_UNIT_TEST(CoalescedWaitersAndHitsEchoCallerCookies) {
        CheckCacheCookies(EBackendResult::Success);
    }

    Y_UNIT_TEST(ErrorWaitersAndHitsEchoCallerCookies) {
        CheckCacheCookies(EBackendResult::Error);
    }
}
