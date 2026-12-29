#include "dst_alterer.h"
#include "dst_remover.h"
#include "private_events.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(DstDeliveryRetry) {
    void CheckDeliveryRetry(bool alter, bool success, bool tableOwnership) {
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationTableOwnership(tableOwnership);
        const auto parent = runtime.AllocateEdgeActor();
        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeTxProxyID(), allocator);

        const TPathId pathId(1, 1);
        const auto actor = runtime.Register(alter
            ? CreateDstAlterer({
                .Parent = parent,
                .SchemeShardId = pathId.OwnerId,
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .DstPathId = pathId,
                .DesiredState = TReplication::EState::Done,
                .ReplicationPathId = TPathId(1, 3),
            })
            : CreateDstRemover({
                .Parent = parent,
                .SchemeShardId = pathId.OwnerId,
                .Proxy = TActorId(),
                .ReplicationId = 1,
                .TargetId = 1,
                .Kind = TReplication::ETargetKind::Table,
                .DstPathId = pathId,
                .ReplicationPathId = TPathId(1, 3),
            }));

        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = pipeCache;
        auto allocate = [&](ui64 txId) {
            runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
            runtime.Send(actor, allocator,
                new TEvTxUserProxy::TEvAllocateTxIdResult(txId, services, {}));
            const auto proposal = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->TabletId, pathId.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(),
                NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
            const auto& tx = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(
                proposal->Get()->Ev.Get())->Record.GetTransaction(0);
            UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId()), TPathId(1, 3));
            UNIT_ASSERT_C(tx.GetOperationType() == (alter
                ? NKikimrSchemeOp::ESchemeOpAlterTable : NKikimrSchemeOp::ESchemeOpDropTable), tx.ShortDebugString());
            if (alter) {
                UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(tx.GetAlterTable().GetPathId()), pathId);
                UNIT_ASSERT(!tx.GetAlterTable().GetReplicationConfig().HasOwnerPathId());
                UNIT_ASSERT_VALUES_EQUAL(tx.GetAlterTable().GetReplicationConfig().GetMode(),
                    NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(tx.GetDrop().GetId(), pathId.LocalPathId);
            }
        };
        allocate(100);

        runtime.SetScheduledEventFilter([](TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>&, TDuration delay, TInstant& deadline) {
            deadline = runtime.GetCurrentTime() + delay;
            return false;
        });

        runtime.Send(actor, pipeCache,
            new TEvPipeCache::TEvDeliveryProblem(pathId.OwnerId + 1, false));
        UNIT_ASSERT(runtime.CaptureScheduledEvents().empty());

        runtime.Send(actor, pipeCache,
            new TEvPipeCache::TEvDeliveryProblem(pathId.OwnerId, false));
        const auto scheduled = runtime.CaptureScheduledEvents();
        UNIT_ASSERT_VALUES_EQUAL(scheduled.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduled.begin()->Event->Type, ui32(TEvents::TSystem::Wakeup));
        UNIT_ASSERT_VALUES_EQUAL(scheduled.begin()->Deadline,
            runtime.GetCurrentTime() + TDuration::Seconds(10));

        // Deliver the captured retry and verify that the destination operation is proposed again.
        runtime.Send(actor, parent, NActors::NewEvent<TEvents::TEvWakeup>());
        allocate(101);
        const TString error = "AlreadyExists unrelated to replication ownership";
        auto reply = [&](ui64 txId, NKikimrScheme::EStatus status) {
            runtime.Send(actor, pipeCache,
                new NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult(status, txId, pathId.OwnerId, error));
        };
        reply(101, success ? NKikimrScheme::StatusSuccess : NKikimrScheme::StatusAlreadyExists);
        auto check = [&](const auto& result) {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->IsSuccess(), success);
            if (!result->Get()->IsSuccess()) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusAlreadyExists);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Error, error);
            }
        };
        if (alter) {
            check(runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(parent));
        } else {
            check(runtime.GrabEdgeEvent<TEvPrivate::TEvDropDstResult>(parent));
        }
    }

    Y_UNIT_TEST_TWIN(AlterRetriesOwnSchemeShard, Success) {
        for (const bool ownership : {false, true}) {
            CheckDeliveryRetry(true, Success, ownership);
        }
    }

    Y_UNIT_TEST_TWIN(DropRetriesOwnSchemeShard, Success) {
        for (const bool ownership : {false, true}) {
            CheckDeliveryRetry(false, Success, ownership);
        }
    }

}

Y_UNIT_TEST_SUITE(DstAlterRetry) {
    namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;

    struct TEnv {
        TTestActorRuntime Runtime;
        TActorId Parent;
        TActorId Allocator;
        TActorId PipeCache;
        TActorId Alterer;
        const TPathId PathId{1, 1};

        explicit TEnv(bool dropTopic = false) {
            Runtime.Initialize(TAppPrepare().Unwrap());
            Parent = Runtime.AllocateEdgeActor();
            Allocator = Runtime.AllocateEdgeActor();
            PipeCache = Runtime.AllocateEdgeActor();
            Runtime.RegisterService(MakeTxProxyID(), Allocator);
            auto* alterer = dropTopic
                ? CreateDstRemover({
                    .Parent = Parent,
                    .SchemeShardId = PathId.OwnerId,
                    .Proxy = TActorId(),
                    .ReplicationId = 1,
                    .TargetId = 1,
                    .Kind = TReplication::ETargetKind::Topic,
                    .DstPathId = PathId,
                    .ReplicationPathId = TPathId(1, 3),
                })
                : CreateDstAlterer({
                    .Parent = Parent,
                    .SchemeShardId = PathId.OwnerId,
                    .ReplicationId = 1,
                    .TargetId = 1,
                    .Kind = TReplication::ETargetKind::Table,
                    .DstPathId = PathId,
                    .DesiredState = TReplication::EState::Done,
                });
            Alterer = Runtime.Register(alterer);
            Runtime.SetScheduledEventFilter([](
                TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>&,
                TDuration delay,
                TInstant& deadline)
            {
                deadline = runtime.GetCurrentTime() + delay;
                return false;
            });
            Allocate(100);
        }

        void Allocate(ui64 txId) {
            Runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(Allocator);
            NTxProxy::TTxProxyServices services;
            services.LeaderPipeCache = PipeCache;
            Runtime.Send(
                Alterer,
                Allocator,
                new TEvTxUserProxy::TEvAllocateTxIdResult(txId, services, {}));
            const auto proposal = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(PipeCache);
            UNIT_ASSERT_VALUES_EQUAL(
                proposal->Get()->Ev->Type(),
                TEvSchemeShard::TEvModifySchemeTransaction::EventType);
            const auto* request = static_cast<TEvSchemeShard::TEvModifySchemeTransaction*>(
                proposal->Get()->Ev.Get());
            UNIT_ASSERT_VALUES_EQUAL(request->Record.GetTxId(), txId);
        }

        void Reply(NKikimrScheme::EStatus status, ui64 txId = 100) {
            auto* response = new TEvSchemeShard::TEvModifySchemeTransactionResult(
                status,
                txId,
                PathId.OwnerId,
                "injected rejection");
            Runtime.Send(Alterer, PipeCache, response);
        }

        void AcceptAndCheckSubscription(ui64 txId) {
            Reply(NKikimrScheme::StatusAccepted, txId);
            const auto subscribe = Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(PipeCache);
            UNIT_ASSERT_VALUES_EQUAL(
                subscribe->Get()->Ev->Type(),
                TEvSchemeShard::TEvNotifyTxCompletion::EventType);
            const auto* request = static_cast<TEvSchemeShard::TEvNotifyTxCompletion*>(subscribe->Get()->Ev.Get());
            UNIT_ASSERT_VALUES_EQUAL(request->Record.GetTxId(), txId);
        }

        void Complete(ui64 txId) {
            Runtime.Send(Alterer, PipeCache, new TEvSchemeShard::TEvNotifyTxCompletionResult(txId));
        }
    };

    Y_UNIT_TEST(RetryTransientRejectionIgnoresObsoleteReplies) {
        const auto statuses = {NKikimrScheme::StatusMultipleModifications, NKikimrScheme::StatusResourceExhausted};
        for (const auto status : statuses) {
            TEnv env;
            env.Reply(status);
            const auto scheduled = env.Runtime.CaptureScheduledEvents();
            UNIT_ASSERT_VALUES_EQUAL(scheduled.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                scheduled.begin()->Deadline,
                env.Runtime.GetCurrentTime() + TDuration::Seconds(10));

            // These replies belong to the rejected attempt. A second delivery
            // failure must not create another timer during its backoff either.
            env.Complete(100);
            env.Reply(NKikimrScheme::StatusAccepted);
            env.Runtime.Send(
                env.Alterer,
                env.PipeCache,
                new TEvPipeCache::TEvDeliveryProblem(env.PathId.OwnerId, false));
            UNIT_ASSERT(env.Runtime.CaptureScheduledEvents().empty());
            env.Runtime.Send(env.Alterer, env.Parent, NActors::NewEvent<TEvents::TEvWakeup>());
            env.Allocate(101);

            env.Reply(NKikimrScheme::StatusAccepted);
            env.Reply(NKikimrScheme::StatusAccessDenied);
            env.Complete(100);
            // Even the current transaction cannot complete before acceptance.
            env.Complete(101);
            env.AcceptAndCheckSubscription(101);
            env.Complete(100);
            UNIT_ASSERT_C(env.Runtime.FindActor(env.Alterer), "Obsolete completion finished the current attempt");
            env.Complete(101);
            UNIT_ASSERT(env.Runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.Parent)->Get()->IsSuccess());
        }
    }

    Y_UNIT_TEST(RetryAfterSubscriptionIgnoresLateCompletion) {
        TEnv env;
        env.AcceptAndCheckSubscription(100);
        env.Runtime.Send(env.Alterer, env.PipeCache,
            new TEvPipeCache::TEvDeliveryProblem(env.PathId.OwnerId, false));
        UNIT_ASSERT_VALUES_EQUAL(env.Runtime.CaptureScheduledEvents().size(), 1);
        env.Runtime.Send(env.Alterer, env.Parent, NActors::NewEvent<TEvents::TEvWakeup>());
        env.Allocate(101);

        env.Complete(100);
        UNIT_ASSERT_C(env.Runtime.FindActor(env.Alterer), "Previous subscription completed the retry before acceptance");

        env.AcceptAndCheckSubscription(101);
        env.Complete(101);
        UNIT_ASSERT(env.Runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.Parent)->Get()->IsSuccess());
    }

    Y_UNIT_TEST(TopicDropRetriesTransientRejection) {
        for (const auto status : {NKikimrScheme::StatusMultipleModifications, NKikimrScheme::StatusResourceExhausted}) {
            TEnv env(true);
            env.Reply(status);
            UNIT_ASSERT_VALUES_EQUAL(env.Runtime.CaptureScheduledEvents().size(), 1);
            env.Complete(100);
            env.Reply(NKikimrScheme::StatusAccepted);
            UNIT_ASSERT_C(env.Runtime.FindActor(env.Alterer), "Rejected attempt completed DROP");
            env.Runtime.Send(env.Alterer, env.Parent, NActors::NewEvent<TEvents::TEvWakeup>());
            env.Allocate(101);
            env.Reply(NKikimrScheme::StatusAccepted, 101);
            env.Runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(env.PipeCache);
            env.Complete(101);
            UNIT_ASSERT(env.Runtime.GrabEdgeEvent<TEvPrivate::TEvDropDstResult>(env.Parent)->Get()->IsSuccess());
        }
    }

    Y_UNIT_TEST(TopicDropReportsPermanentRejection) {
        TEnv env(true);
        env.Reply(NKikimrScheme::StatusAccessDenied);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvDropDstResult>(env.Parent);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusAccessDenied);
        UNIT_ASSERT(env.Runtime.CaptureScheduledEvents().empty());
    }

    Y_UNIT_TEST(PermanentRejectionRemainsError) {
        TEnv env;
        env.Reply(NKikimrScheme::StatusAccessDenied);
        const auto result = env.Runtime.GrabEdgeEvent<TEvPrivate::TEvAlterDstResult>(env.Parent);
        UNIT_ASSERT(!result->Get()->IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusAccessDenied);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Error, "injected rejection");
        UNIT_ASSERT(env.Runtime.CaptureScheduledEvents().empty());
    }
}

}
