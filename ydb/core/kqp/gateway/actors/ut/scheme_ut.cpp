#include <ydb/core/kqp/gateway/actors/scheme.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;

struct TFixture {
    static constexpr ui64 SchemeShard = 42;
    static constexpr ui64 TxId = 100;

    TTestBasicRuntime Runtime;
    TActorId Proxy;
    TActorId Tablet;
    TActorId Actor;
    TVector<TActorId> Pipes;
    TVector<TActorId> ClosedPipes;
    ui32 Proposals = 0;
    NThreading::TPromise<TSchemeOpRequestHandler::TResult> Promise = NThreading::NewPromise<TSchemeOpRequestHandler::TResult>();
    TTestActorRuntimeBase::TEventObserverHolder Observer;

    TFixture() {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Proxy = Runtime.AllocateEdgeActor();
        Tablet = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeTxProxyID(), Proxy);
        Runtime.SetRegistrationObserverFunc([&](auto&, const TActorId& parent, const TActorId& child) {
            if (Actor && parent == Actor) {
                Pipes.push_back(child);
            }
        });
        Runtime.SetEventFilter([&](auto&, auto& ev) {
            if (ev->GetTypeRewrite() == TEvTxUserProxy::TEvProposeTransaction::EventType ||
                ev->GetTypeRewrite() == TEvSchemeShard::TEvModifySchemeTransaction::EventType) {
                ++Proposals;
            }
            return false;
        });
        Observer = Runtime.AddObserver([&](auto& ev) {
            if (Find(Pipes, ev->Recipient) == Pipes.end()) {
                return;
            }
            if (ev->GetTypeRewrite() == TEvTabletPipe::EvSend) {
                Runtime.Send(new IEventHandle(Tablet, ev->Sender, ev->ReleaseBase().Release()));
            } else if (ev->GetTypeRewrite() == TEvents::TEvPoisonPill::EventType) {
                ClosedPipes.push_back(ev->Recipient);
            }
            // Control connection and disconnection without running the real pipe.
            ev.Reset();
        });

        Actor = Runtime.Register(new TSchemeOpRequestHandler(new TEvTxUserProxy::TEvProposeTransaction, Promise, true));
        Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransaction>(Proxy);
    }

    void Accept() {
        auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(TEvTxUserProxy::TResultStatus::ExecInProgress);
        response->Record.SetTxId(TxId);
        response->Record.SetSchemeShardTabletId(SchemeShard);
        response->Record.SetSchemeShardOperationId("operation-id");
        Runtime.Send(new IEventHandle(Actor, Proxy, response.Release()));
        Subscription();
    }

    void Subscription() {
        auto request = Runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletion>(Tablet);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetTxId(), TxId);
    }

    void Connect(TActorId pipe, NKikimrProto::EReplyStatus status = NKikimrProto::OK) {
        Runtime.Send(new IEventHandle(Actor, pipe,
            new TEvTabletPipe::TEvClientConnected(SchemeShard, status, pipe, Tablet, true, false, 1)));
    }

    void Destroy(TActorId pipe) {
        Runtime.Send(new IEventHandle(Actor, pipe, new TEvTabletPipe::TEvClientDestroyed(SchemeShard, pipe, Tablet)));
    }

    void Reconnect() {
        const auto count = Pipes.size();
        Connect(Pipes.back());
        Destroy(Pipes.back());
        Runtime.WaitFor("replacement pipe or response", [&] {
            return Pipes.size() > count || Promise.IsReady();
        });
        UNIT_ASSERT_C(!Promise.IsReady(), "Accepted scheme transaction must survive a pipe disconnect");
        UNIT_ASSERT_VALUES_EQUAL(Pipes.size(), count + 1);
        Subscription();
    }

    void Complete() {
        Runtime.Send(new IEventHandle(Actor, Tablet, new TEvSchemeShard::TEvNotifyTxCompletionResult(TxId)));
        Runtime.WaitFor("scheme transaction result", [&] { return Promise.IsReady(); });
        const auto result = Promise.GetFuture().GetValueSync();
        UNIT_ASSERT_C(result.Success(), result.Issues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.OperationId, "operation-id");
        CheckCleanup();
    }

    void CheckCleanup() {
        UNIT_ASSERT(!Runtime.FindActor(Actor));
        Runtime.WaitFor("completion pipe closed", [&] {
            return Find(ClosedPipes, Pipes.back()) != ClosedPipes.end();
        });
        UNIT_ASSERT_VALUES_EQUAL(Proposals, 1);
    }

};

} // namespace

Y_UNIT_TEST_SUITE(KqpSchemeOpRequestHandler) {
    Y_UNIT_TEST(CompleteAcceptedTransaction) {
        TFixture f;
        f.Accept();
        f.Connect(f.Pipes.back());
        f.Complete();
    }

    Y_UNIT_TEST(ResubscribeAcceptedTransactionAfterDisconnect) {
        TFixture f;
        f.Accept();
        f.Reconnect();
        f.Reconnect();
        f.Connect(f.Pipes.back());
        f.Complete();
    }

    Y_UNIT_TEST(IgnoreStalePipeEventsAndUnrelatedCompletion) {
        TFixture f;
        f.Accept();
        const auto oldPipe = f.Pipes.back();
        f.Reconnect();

        f.Connect(oldPipe, NKikimrProto::ERROR);
        f.Destroy(oldPipe);
        f.Runtime.Send(new IEventHandle(f.Actor, f.Tablet, new TEvSchemeShard::TEvNotifyTxCompletionResult(TFixture::TxId + 1)));
        UNIT_ASSERT(!f.Promise.IsReady());
        UNIT_ASSERT_VALUES_EQUAL(f.Pipes.size(), 2);

        f.Connect(f.Pipes.back());
        f.Complete();
    }

    Y_UNIT_TEST_TWIN(FailedCompletionConnectionHasUnknownOutcome, Reconnect) {
        TFixture f;
        f.Accept();
        if (Reconnect) {
            f.Reconnect();
        }
        f.Connect(f.Pipes.back(), NKikimrProto::ERROR);
        f.Runtime.WaitFor("unknown scheme transaction outcome", [&] { return f.Promise.IsReady(); });
        const auto result = f.Promise.GetFuture().GetValueSync();
        UNIT_ASSERT(!result.Success());
        UNIT_ASSERT_VALUES_EQUAL(result.Issues().Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.Issues().begin()->GetCode(), static_cast<ui32>(NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN));
        f.CheckCleanup();
    }
}

} // namespace NKikimr::NKqp
