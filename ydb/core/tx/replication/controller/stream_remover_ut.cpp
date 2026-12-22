#include "private_events.h"
#include "stream_remover.h"

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(StreamRemover) {
    class TRemoverSetup {
    public:
        TTestActorRuntime Runtime;
        TActorId Parent;
        TActorId Proxy;
        TActorId Remover;

        TRemoverSetup() {
            Runtime.Initialize(TAppPrepare().Unwrap());
            Parent = Runtime.AllocateEdgeActor();
            Proxy = Runtime.AllocateEdgeActor();
            Remover = Runtime.Register(CreateStreamRemover({
                .Parent = Parent,
                .Proxy = Proxy,
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .SrcPath = "/Root/Table",
                .StreamName = "Stream",
            }));
            Runtime.EnableScheduleForActor(Remover);
        }

        void Allow() {
            UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvPrivate::TEvRequestDropStream>(Parent));
            Runtime.Send(Remover, Parent, NActors::NewEvent<TEvPrivate::TEvAllowDropStream>());
        }

        void Reply(const TActorId& proxy, NYdb::EStatus status) {
            const auto request = Runtime.GrabEdgeEvent<TEvYdbProxy::TEvAlterTableRequest>(proxy);
            Runtime.Send(IEventHandle::Create(Remover, proxy,
                NActors::NewEvent<TEvYdbProxy::TEvAlterTableResponse>(NYdb::TStatus(status, {})), 0, request->Cookie));
        }

        void FailRetryably() {
            Allow();
            Reply(Proxy, NYdb::EStatus::UNAVAILABLE);
            UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvPrivate::TEvCancelDropStream>(Parent));
        }

        void Finish() {
            const auto result = Runtime.GrabEdgeEvent<TEvPrivate::TEvDropStreamResult>(Parent);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status.GetStatus(), NYdb::EStatus::SUCCESS);
        }
    };

    Y_UNIT_TEST(RetryReleasesPermission) {
        TRemoverSetup setup;
        setup.FailRetryably();
        const auto releasedAt = setup.Runtime.GetCurrentTime();
        setup.Allow();
        UNIT_ASSERT(setup.Runtime.GetCurrentTime() - releasedAt >= TDuration::Seconds(10));
        setup.Reply(setup.Proxy, NYdb::EStatus::SUCCESS);
        setup.Finish();
    }

    Y_UNIT_TEST(PoisonWhileWaitingForRetryDoesNotCancelAgain) {
        TRemoverSetup setup;
        setup.FailRetryably();
        setup.Runtime.Send(setup.Remover, setup.Parent, new TEvents::TEvPoison());
        UNIT_ASSERT(!setup.Runtime.GrabEdgeEvent<TEvPrivate::TEvCancelDropStream>(setup.Parent, TDuration::Seconds(1)));
    }

    Y_UNIT_TEST(ProxyUpdateWhileWaitingForRetryRequestsPermission) {
        TRemoverSetup setup;
        setup.FailRetryably();
        const auto proxy = setup.Runtime.AllocateEdgeActor();
        setup.Runtime.Send(setup.Remover, setup.Parent, NActors::NewEvent<TEvPrivate::TEvUpdateYdbProxy>(proxy));
        setup.Allow();
        setup.Reply(proxy, NYdb::EStatus::SUCCESS);
        setup.Finish();
    }
}

}
