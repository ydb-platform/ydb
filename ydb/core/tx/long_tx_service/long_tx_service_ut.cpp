#include "long_tx_service.h"

#include "snapshots_storage.h"

#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>
#include <ydb/core/tx/scheme_board/cache.h>
#include <ydb/core/tx/tx.h>

#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tenant_runtime.h>

#include <ydb/library/actors/interconnect/interconnect_impl.h>
#include <ydb/library/testlib/helpers.h>
#include <library/cpp/testing/unittest/registar.h>
#include <algorithm>

namespace NKikimr {
namespace NLongTxService {

    namespace {

        TTenantTestConfig::TTenantPoolConfig MakeDefaultTenantPoolConfig() {
            TTenantTestConfig::TTenantPoolConfig res = {
                // Static slots {tenant, {cpu, memory, network}}
                {
                    { {DOMAIN1_NAME, {1, 1, 1}} },
                },
                // NodeType
                "storage"
            };
            return res;
        }

        TTenantTestConfig MakeTenantTestConfig(bool fakeSchemeShard, size_t nodesCount = 2) {
            TVector<TTenantTestConfig::TNodeConfig> nodes(nodesCount, {MakeDefaultTenantPoolConfig()});
            TTenantTestConfig res = {
                // Domains {name, schemeshard {{ subdomain_names }}}
                {{{DOMAIN1_NAME, SCHEME_SHARD1_ID, TVector<TString>()}}},
                // HiveId
                HIVE_ID,
                // FakeTenantSlotBroker
                true,
                // FakeSchemeShard
                fakeSchemeShard,
                // CreateConsole
                false,
                // Nodes {tenant_pool_config}
                nodes,
                // DataCenterCount
                1
            };
            return res;
        }

        void StartSchemeCache(TTestActorRuntime& runtime, const TString& root = DOMAIN1_NAME) {
            for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
                auto cacheConfig = MakeIntrusive<NSchemeCache::TSchemeCacheConfig>();
                cacheConfig->Roots.emplace_back(1, SCHEME_SHARD1_ID, root);
                cacheConfig->Counters = new ::NMonitoring::TDynamicCounters();

                IActor* schemeCache = CreateSchemeBoardSchemeCache(cacheConfig.Get());
                TActorId schemeCacheId = runtime.Register(schemeCache, nodeIndex);
                runtime.RegisterService(MakeSchemeCacheID(), schemeCacheId, nodeIndex);
            }
        }

        void SimulateSleep(TTestActorRuntime& runtime, TDuration duration) {
            auto sender = runtime.AllocateEdgeActor();
            runtime.Schedule(IEventHandle::Create(sender, sender, NActors::NewEvent<TEvents::TEvWakeup>()), duration);
            runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(sender);
        }

        NKikimrConfig::TAppConfig MakeSnapshotRegistrationTestConfig(bool locking = true) {
            NKikimrConfig::TAppConfig config;
            config.MutableFeatureFlags()->SetEnableSnapshotsLocking(locking);
            auto& service = *config.MutableLongTxServiceConfig();
            service.SetLocalSnapshotPromotionTimeSeconds(5);
            service.SetSnapshotsExchangeIntervalSeconds(1);
            service.SetSnapshotsRegistryUpdateIntervalSeconds(1);
            service.SetPrefillTimeoutSeconds(1);
            return config;
        }

        void CheckAutomaticSnapshotRegistrationWindow(ui64 ageMs, bool locking) {
            TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), MakeSnapshotRegistrationTestConfig(locking));
            StartSchemeCache(runtime);
            SimulateSleep(runtime, TDuration::Seconds(10));
            const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
            const auto sender = runtime.AllocateEdgeActor();
            TActorId serviceActor, firstAcquireActor;
            TRowVersion original;
            ui32 attempts = 0;

            auto requestObserver = runtime.AddObserver<TEvLongTxService::TEvAcquireReadSnapshot>([&](auto& ev) {
                if (ev->Sender == sender) {
                    serviceActor = ev->GetRecipientRewrite();
                }
            });
            auto stepObserver = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStep>([&](auto& ev) {
                if (++attempts == 1) {
                    firstAcquireActor = ev->Sender;
                }
            });
            auto replyObserver = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
                // Control coordinator output independently of its planning activity.
                ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds());
                if (ev->GetRecipientRewrite() == firstAcquireActor) {
                    original = TRowVersion(ev->Get()->Record.GetStep(), Max<ui64>());
                }
            });
            auto completionObserver = runtime.AddObserver<>([&](auto& ev) {
                if (firstAcquireActor && ev->Sender == firstAcquireActor && ev->GetRecipientRewrite() == serviceActor) {
                    // The child has already accepted a fresh coordinator reply. Make it
                    // reach the registration boundary only in the parent's mailbox.
                    runtime.UpdateCurrentTime(TInstant::MilliSeconds(original.Step + ageMs));
                }
            });

            runtime.Send(IEventHandle::Create(
                             service, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1"), 0, 123), 0, true);
            const auto response = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
            const auto& result = *response->Get();
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, Ydb::StatusIds::SUCCESS, result.Issues.ToString());
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 123);
            UNIT_ASSERT_VALUES_EQUAL(bool(result.SnapshotHandle), locking);
            const bool retry = locking && ageMs > 5000;
            UNIT_ASSERT_VALUES_EQUAL(attempts, retry ? 2 : 1);
            if (retry) {
                UNIT_ASSERT(result.Snapshot > original);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result.Snapshot, original);
            }
        }

        void CheckBeginTransactionSnapshotFreshness(ui64 ageMs, bool locking, bool writable) {
            TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), MakeSnapshotRegistrationTestConfig(locking));
            StartSchemeCache(runtime);
            SimulateSleep(runtime, TDuration::Seconds(10));
            const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
            const auto sender = runtime.AllocateEdgeActor();
            TActorId serviceActor, firstAcquireActor;
            TRowVersion original, retried;
            ui32 attempts = 0;

            auto requestObserver = runtime.AddObserver<TEvLongTxService::TEvBeginTx>([&](auto& ev) {
                if (ev->Sender == sender) {
                    serviceActor = ev->GetRecipientRewrite();
                }
            });
            auto stepObserver = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStep>([&](auto& ev) {
                if (++attempts == 1) {
                    firstAcquireActor = ev->Sender;
                }
            });
            auto replyObserver = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
                ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds());
                const TRowVersion version(ev->Get()->Record.GetStep(), Max<ui64>());
                if (ev->GetRecipientRewrite() == firstAcquireActor) {
                    original = version;
                } else {
                    retried = version;
                }
            });
            auto completionObserver = runtime.AddObserver<>([&](auto& ev) {
                if (firstAcquireActor && ev->Sender == firstAcquireActor && ev->GetRecipientRewrite() == serviceActor) {
                    // Check the admission point in LongTxService, after the
                    // acquisition child has already accepted a fresh reply.
                    runtime.UpdateCurrentTime(TInstant::MilliSeconds(original.Step + ageMs));
                }
            });

            const auto mode = writable ? NKikimrLongTxService::TEvBeginTx::MODE_READ_WRITE
                                       : NKikimrLongTxService::TEvBeginTx::MODE_READ_ONLY;
            runtime.Send(new IEventHandle(service, sender, new TEvLongTxService::TEvBeginTx("/dc-1", mode), 0, 123), 0, true);
            const auto response = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 123);
            const auto txId = response->Get()->GetLongTxId();
            UNIT_ASSERT_VALUES_EQUAL(txId.NodeId, writable ? runtime.GetNodeId(0) : 0);
            UNIT_ASSERT_VALUES_EQUAL(txId.UniqueId != TULID::Min(), writable);
            const bool retry = locking && ageMs > 5000;
            UNIT_ASSERT_VALUES_EQUAL(attempts, retry ? 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(txId.Snapshot, retry ? retried : original);
            if (retry) {
                UNIT_ASSERT(txId.Snapshot > original);
            }
            if (writable) {
                // The retry changes only the snapshot, keeping the transaction
                // identity allocated before the original coordinator reply.
                UNIT_ASSERT(txId.UniqueId.GetTimeMs() <= original.Step);
                runtime.Send(new IEventHandle(service, sender, new TEvLongTxService::TEvRollbackTx(txId), 0, 124), 0, true);
                const auto rollback = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvRollbackTxResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(rollback->Cookie, 124);
                UNIT_ASSERT_VALUES_EQUAL(rollback->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            }
        }

    }

Y_UNIT_TEST_SUITE(LongTxService) {

    Y_UNIT_TEST(BasicTransactions) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(true));
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);

        auto sender1 = runtime.AllocateEdgeActor(0);
        auto service1 = MakeLongTxServiceID(runtime.GetNodeId(0));
        auto sender2 = runtime.AllocateEdgeActor(1);
        auto service2 = MakeLongTxServiceID(runtime.GetNodeId(1));

        TLongTxId txId;

        // Begin a new transaction at node 1
        {
            runtime.Send(
                new IEventHandle(service1, sender1,
                    new TEvLongTxService::TEvBeginTx("/dc-1",
                        NKikimrLongTxService::TEvBeginTx::MODE_WRITE_ONLY)),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLongTxId().GetNodeId(), runtime.GetNodeId(0));
            txId = msg->GetLongTxId();
        }

        // Issue an empty attach message at node 2
        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvAttachColumnShardWrites(txId)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAttachColumnShardWritesResult>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }

        // Commit this transaction at node 2
        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvCommitTx(txId)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvCommitTxResult>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }

        // Rollback this transaction at node 2
        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvRollbackTx(txId)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvRollbackTxResult>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::BAD_SESSION);
        }

        auto observer = [&](auto& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvLongTxService::TEvRollbackTxResult::EventType: {
                    ui32 node1 = ev->Sender.NodeId();
                    ui32 node2 = ev->Recipient.NodeId();
                    if (node1 != node2) {
                        auto proxy = runtime.GetInterconnectProxy(0, 1);
                        runtime.Send(
                            IEventHandle::Create(proxy, {}, NActors::NewEvent<TEvInterconnect::TEvDisconnect>()),
                            0, true);
                        return TTestBasicRuntime::EEventAction::DROP;
                    }
                    break;
                }
            }
            return TTestBasicRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observer);

        // Rollback this transaction at node 2
        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvRollbackTx(txId)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvRollbackTxResult>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::UNDETERMINED);
        }

        // Change txId to a non-existant node and try to commit
        {
            auto badTxId = txId;
            badTxId.NodeId = runtime.GetNodeId(1) + 1;
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvCommitTx(badTxId)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvCommitTxResult>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE);
        }
    }

    Y_UNIT_TEST(AcquireSnapshot) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(false));
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        auto sender1 = runtime.AllocateEdgeActor(0);
        auto service1 = MakeLongTxServiceID(runtime.GetNodeId(0));

        // Sleep a little, so there's at least one plan step generated
        SimulateSleep(runtime, TDuration::Seconds(1));

        // Send an acquire read snapshot for node 1
        {
            runtime.Send(
                IEventHandle::Create(service1, sender1,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1")),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
        }

        // Begin a new read-only transaction at node 1
        {
            runtime.Send(
                new IEventHandle(service1, sender1,
                    new TEvLongTxService::TEvBeginTx("/dc-1",
                        NKikimrLongTxService::TEvBeginTx::MODE_READ_ONLY)),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            auto txId = msg->GetLongTxId();
            UNIT_ASSERT_VALUES_EQUAL(txId.NodeId, 0);
            UNIT_ASSERT_C(txId.Snapshot > TRowVersion::Min(), "Unexpected snapshot @ " << txId.Snapshot);
        }

        // Begin a new read-write transaction at node 1
        {
            runtime.Send(
                new IEventHandle(service1, sender1,
                    new TEvLongTxService::TEvBeginTx("/dc-1",
                        NKikimrLongTxService::TEvBeginTx::MODE_READ_WRITE)),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            auto txId = msg->GetLongTxId();
            UNIT_ASSERT_VALUES_EQUAL(txId.NodeId, runtime.GetNodeId(0));
            UNIT_ASSERT_C(txId.Snapshot > TRowVersion::Min(), "Unexpected snapshot @ " << txId.Snapshot);
        }
    }

    Y_UNIT_TEST(LockSubscribe) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(true));
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);

        TInstant lockTimestamp = TInstant::MicroSeconds(123456789);
        TLockHandle handle(123, runtime.GetActorSystem(0), lockTimestamp);

        auto node1 = runtime.GetNodeId(0);
        auto sender1 = runtime.AllocateEdgeActor(0);
        auto service1 = MakeLongTxServiceID(node1);
        auto node2 = runtime.GetNodeId(1);
        auto sender2 = runtime.AllocateEdgeActor(1);
        auto service2 = MakeLongTxServiceID(node2);

        {
            runtime.Send(
                new IEventHandle(service1, sender1,
                    new TEvLongTxService::TEvSubscribeLock(987, node1)),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 987u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(), node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND);
        }

        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvSubscribeLock(987, node1)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 987u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(),node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND);
        }

        {
            runtime.Send(
                new IEventHandle(service1, sender1,
                    new TEvLongTxService::TEvSubscribeLock(123, node1)),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 123u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(), node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetLockTimestamp(), lockTimestamp);
        }

        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvSubscribeLock(123, node1)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 123u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(), node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetLockTimestamp(), lockTimestamp);
        }

        {
            // move lock handle out, so it unregisters itself
            auto movedOut = std::move(handle);
        }

        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender1);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 123u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(), node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND);
        }

        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 123u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(), node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND);
        }

        // Block all cross-node TEvSubscribeLock messages and disconnect instead
        size_t disconnectCount = 0;
        auto observer = [&](auto& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvLongTxService::TEvSubscribeLock::EventType: {
                    ui32 node1 = ev->Sender.NodeId();
                    ui32 node2 = ev->Recipient.NodeId();
                    if (node1 != node2) {
                        ++disconnectCount;
                        auto proxy = runtime.GetInterconnectProxy(0, 1);
                        runtime.Send(
                            IEventHandle::Create(proxy, {}, NActors::NewEvent<TEvInterconnect::TEvDisconnect>()),
                            0, true);
                        // Advance time on each disconnect, so timeout happens faster
                        runtime.AdvanceCurrentTime(TDuration::Seconds(5));
                        return TTestBasicRuntime::EEventAction::DROP;
                    }
                    break;
                }
            }
            return TTestBasicRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observer);

        // Try to subscribe to the lock of a disconnecting node
        // We should eventually get an unavailable result
        {
            runtime.Send(
                new IEventHandle(service2, sender2,
                    new TEvLongTxService::TEvSubscribeLock(234, node1)),
                1, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(sender2);
            const auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockId(), 234u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetLockNode(), node1);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE);
        }

        // We expect multiple disconnects before unavailable result is returned
        UNIT_ASSERT_GE(disconnectCount, 3);
    }

    Y_UNIT_TEST(AutomaticSnapshotRegistrationWindow) {
        for (const ui64 ageMs : { 4999, 5000, 5001 }) {
            CheckAutomaticSnapshotRegistrationWindow(ageMs, true);
        }
    }

    Y_UNIT_TEST(AutomaticSnapshotRegistrationWindowIsDisabledWithoutLocking) {
        CheckAutomaticSnapshotRegistrationWindow(6000, false);
    }

    Y_UNIT_TEST_TWIN(DelayedSnapshotAcquisitionRetriesWholeBatch, Writable) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), MakeSnapshotRegistrationTestConfig());
        StartSchemeCache(runtime);
        SimulateSleep(runtime, TDuration::Seconds(10));
        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
        const auto sender = runtime.AllocateEdgeActor();
        const auto otherSender = runtime.AllocateEdgeActor();
        const auto beginSender = runtime.AllocateEdgeActor();
        const ::NKikimr::TTableId table(0, 1), otherTable(0, 2), unrelatedTable(0, 3);
        TActorId serviceActor, firstAcquireActor;
        TRowVersion original, retried;
        ui32 attempts = 0;

        auto requestObserver = runtime.AddObserver<TEvLongTxService::TEvAcquireReadSnapshot>([&](auto& ev) {
            if (ev->Sender == sender) {
                serviceActor = ev->GetRecipientRewrite();
            }
        });
        auto stepObserver = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStep>([&](auto& ev) {
            if (++attempts == 1) {
                firstAcquireActor = ev->Sender;
            }
        });
        auto replyObserver = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
            ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds());
            const TRowVersion version(ev->Get()->Record.GetStep(), Max<ui64>());
            if (ev->GetRecipientRewrite() == firstAcquireActor) {
                original = version;
            } else {
                retried = version;
            }
        });
        NActors::TBlockEvents<IEventHandle> delayed(runtime, [&](const auto& ev) {
            return firstAcquireActor && ev->Sender == firstAcquireActor && ev->GetRecipientRewrite() == serviceActor;
        });

        // Both public APIs must wait for the same fresh coordinator version.
        runtime.Send(IEventHandle::Create(service, sender,
                         NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{ table }), 0, 11), 0, true);
        runtime.Send(IEventHandle::Create(service, otherSender,
                         NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{ otherTable }), 0, 12), 0, true);
        runtime.Send(new IEventHandle(service, beginSender,
                         new TEvLongTxService::TEvBeginTx("/dc-1", Writable
                                 ? NKikimrLongTxService::TEvBeginTx::MODE_READ_WRITE
                                 : NKikimrLongTxService::TEvBeginTx::MODE_READ_ONLY), 0, 13),
            0, true);
        runtime.WaitFor("the completed acquisition is delayed in the service mailbox", [&] {
            return !delayed.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT(original > TRowVersion::Min());
        SimulateSleep(runtime, TDuration::Seconds(6));
        delayed.Stop().Unblock();

        const auto begun = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(beginSender);
        UNIT_ASSERT_VALUES_EQUAL(begun->Cookie, 13);
        UNIT_ASSERT_VALUES_EQUAL(begun->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        const auto txId = begun->Get()->GetLongTxId();
        UNIT_ASSERT_VALUES_EQUAL(txId.Snapshot, retried);
        UNIT_ASSERT_VALUES_EQUAL(txId.NodeId, Writable ? runtime.GetNodeId(0) : 0);
        UNIT_ASSERT_VALUES_EQUAL(txId.UniqueId != TULID::Min(), Writable);
        const auto acquired = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        const auto other = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(otherSender);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Cookie, 11);
        UNIT_ASSERT_VALUES_EQUAL(other->Cookie, 12);
        for (const auto* result : { acquired->Get(), other->Get() }) {
            UNIT_ASSERT_VALUES_EQUAL_C(result->Status, Ydb::StatusIds::SUCCESS, result->Issues.ToString());
            UNIT_ASSERT_VALUES_EQUAL(result->DatabaseName, "/dc-1");
            UNIT_ASSERT_VALUES_EQUAL(result->Snapshot, retried);
            UNIT_ASSERT(result->SnapshotHandle);
        }
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2);
        UNIT_ASSERT(retried > original);

        SimulateSleep(runtime, TDuration::Seconds(8));
        const auto registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
        UNIT_ASSERT(registry);
        UNIT_ASSERT(registry->HasSnapshot(table, retried));
        UNIT_ASSERT(registry->HasSnapshot(otherTable, retried));
        UNIT_ASSERT(!registry->HasSnapshot(unrelatedTable, retried));
        UNIT_ASSERT(!registry->HasSnapshot(table, original));

        if constexpr (Writable) {
            UNIT_ASSERT(txId.UniqueId.GetTimeMs() <= original.Step);
            runtime.Send(new IEventHandle(service, beginSender, new TEvLongTxService::TEvRollbackTx(txId)), 0, true);
            const auto rollback = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvRollbackTxResult>(beginSender);
            UNIT_ASSERT_VALUES_EQUAL(rollback->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST_TWIN(DelayedBeginTransactionSnapshotIsReacquired, Writable) {
        CheckBeginTransactionSnapshotFreshness(6000, true, Writable);
    }

    Y_UNIT_TEST_TWIN(BeginTransactionFreshnessCheckIsDisabledWithoutLocking, Writable) {
        CheckBeginTransactionSnapshotFreshness(6000, false, Writable);
    }

    Y_UNIT_TEST_TWIN(RepeatedStaleBeginTransactionSnapshotFails, Writable) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), MakeSnapshotRegistrationTestConfig());
        StartSchemeCache(runtime);
        SimulateSleep(runtime, TDuration::Seconds(10));
        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
        const auto sender = runtime.AllocateEdgeActor();
        const auto mode = Writable ? NKikimrLongTxService::TEvBeginTx::MODE_READ_WRITE
                                   : NKikimrLongTxService::TEvBeginTx::MODE_READ_ONLY;
        TVector<TInstant> attempts;
        auto observer = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
            attempts.push_back(runtime.GetCurrentTime());
            ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds() - 5001);
        });

        runtime.Send(new IEventHandle(service, sender, new TEvLongTxService::TEvBeginTx("/dc-1", mode), 0, 123), 0, true);
        const auto response = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 123);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(!response->Get()->Record.HasLongTxId());
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 4);
        for (size_t i = 1; i < attempts.size(); ++i) {
            UNIT_ASSERT(attempts[i] - attempts[i - 1] >= TDuration::MilliSeconds(100));
        }

        // A failed batch must not keep the acquisition slot or poison the next
        // transaction started by the same sender.
        observer.Remove();
        TRowVersion fresh;
        auto freshReply = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
            ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds());
            fresh = TRowVersion(ev->Get()->Record.GetStep(), Max<ui64>());
        });
        runtime.Send(new IEventHandle(service, sender, new TEvLongTxService::TEvBeginTx("/dc-1", mode), 0, 124), 0, true);
        const auto acquired = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvBeginTxResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Cookie, 124);
        UNIT_ASSERT_VALUES_EQUAL_C(acquired->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            acquired->Get()->Record.ShortDebugString());
        const auto txId = acquired->Get()->GetLongTxId();
        UNIT_ASSERT_VALUES_EQUAL(txId.Snapshot, fresh);
        UNIT_ASSERT_VALUES_EQUAL(txId.NodeId, Writable ? runtime.GetNodeId(0) : 0);
        UNIT_ASSERT_VALUES_EQUAL(txId.UniqueId != TULID::Min(), Writable);
        if constexpr (Writable) {
            runtime.Send(new IEventHandle(service, sender, new TEvLongTxService::TEvRollbackTx(txId), 0, 125), 0, true);
            const auto rollback = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvRollbackTxResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(rollback->Cookie, 125);
            UNIT_ASSERT_VALUES_EQUAL(rollback->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(RepeatedStaleSnapshotAcquisitionFailsWithoutRetention) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), MakeSnapshotRegistrationTestConfig());
        StartSchemeCache(runtime);
        SimulateSleep(runtime, TDuration::Seconds(10));
        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
        const auto sender = runtime.AllocateEdgeActor();
        const ::NKikimr::TTableId table(0, 1);
        TVector<TInstant> attempts;
        auto observer = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
            attempts.push_back(runtime.GetCurrentTime());
            ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds() - 5001);
        });

        runtime.Send(IEventHandle::Create(service, sender,
                         NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{ table }), 0, 123), 0, true);
        const auto response = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 123);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(!response->Get()->SnapshotHandle);
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 4);
        for (size_t i = 1; i < attempts.size(); ++i) {
            UNIT_ASSERT(attempts[i] - attempts[i - 1] >= TDuration::MilliSeconds(100));
        }

        SimulateSleep(runtime, TDuration::Seconds(8));
        const auto registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
        UNIT_ASSERT(registry);
        UNIT_ASSERT(registry->GetActiveSnapshots(table).empty());

        // Exhaustion must release the database's acquisition slot and must not
        // leave a duplicate registration for this sender.
        observer.Remove();
        auto freshReply = runtime.AddObserver<TEvTxProxy::TEvAcquireReadStepResult>([&](auto& ev) {
            ev->Get()->Record.SetStep(runtime.GetCurrentTime().MilliSeconds());
        });
        runtime.Send(IEventHandle::Create(service, sender,
                         NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{ table }), 0, 124), 0, true);
        const auto acquired = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Cookie, 124);
        UNIT_ASSERT_VALUES_EQUAL_C(acquired->Get()->Status, Ydb::StatusIds::SUCCESS, acquired->Get()->Issues.ToString());
        UNIT_ASSERT(acquired->Get()->SnapshotHandle);
    }

    Y_UNIT_TEST(ExplicitSnapshotRegistrationWithDatabaseDomainHint) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), MakeSnapshotRegistrationTestConfig());
        StartSchemeCache(runtime);
        runtime.GetAppData().EnableMvccSnapshotWithLegacyDomainRoot = false;
        SimulateSleep(runtime, TDuration::Seconds(10));

        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
        const auto sender = runtime.AllocateEdgeActor();
        const TRowVersion version(runtime.GetCurrentTime().MilliSeconds(), 123);
        auto* request = NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>(
            TString(), TVector<TTableId>{}, version);
        request->DatabaseDomainHint = TPathId(DOMAIN1_KEY.first, DOMAIN1_KEY.second);
        runtime.Send(IEventHandle::Create(service, sender, request, 0, 123), 0, true);

        const auto result = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->DatabaseName, "/dc-1");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Snapshot, version);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 123);
        UNIT_ASSERT(result->Get()->SnapshotHandle);
    }

    Y_UNIT_TEST(ExplicitSnapshotRegistrationWindow) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(true);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(5);
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), appConfig);
        StartSchemeCache(runtime);
        SimulateSleep(runtime, TDuration::Seconds(10));
        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));

        struct TCase {
            ui64 AgeMs;
            Ydb::StatusIds::StatusCode Status;
        };

        const TCase cases[] = {
            { 5001, Ydb::StatusIds::PRECONDITION_FAILED },
            { 5000, Ydb::StatusIds::SUCCESS },
            { 4999, Ydb::StatusIds::SUCCESS },
        };
        for (const auto& test : cases) {
            const auto sender = runtime.AllocateEdgeActor();
            TRowVersion requested;
            // Set the age at delivery so mailbox latency cannot shift the boundary.
            auto observer = runtime.AddObserver<TEvLongTxService::TEvAcquireReadSnapshot>([&](auto& ev) {
                if (ev->Sender == sender) {
                    requested = TRowVersion(runtime.GetCurrentTime().MilliSeconds() - test.AgeMs, 123);
                    ev->Get()->Snapshot = requested;
                }
            });
            runtime.Send(
                IEventHandle::Create(service, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1")), 0, true);
            const auto response = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
            const auto& result = *response->Get();
            UNIT_ASSERT_VALUES_EQUAL_C(result.Status, test.Status, result.Issues.ToString());
            if (test.Status == Ydb::StatusIds::SUCCESS) {
                UNIT_ASSERT_VALUES_EQUAL(result.Snapshot, requested);
                UNIT_ASSERT(result.SnapshotHandle);
            } else {
                UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToString(), "outside the safe registration window");
                UNIT_ASSERT(!result.SnapshotHandle);
            }
        }
        for (const TRowVersion version : { TRowVersion(0, 1), TRowVersion(Max<ui64>(), 1) }) {
            const auto sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(service, sender,
                             NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{}, version)), 0, true);
            const auto response = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT(!response->Get()->SnapshotHandle);
        }
    }

    Y_UNIT_TEST(ExplicitSnapshotRetentionRequiresLocking) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(false);
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), appConfig);
        StartSchemeCache(runtime);
        SimulateSleep(runtime, TDuration::Seconds(1));
        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
        const auto sender = runtime.AllocateEdgeActor();
        const TRowVersion version(runtime.GetCurrentTime().MilliSeconds(), 123);
        runtime.Send(IEventHandle::Create(
                         service, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{}, version)), 0, true);
        const auto rejected = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Status, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_STRING_CONTAINS(rejected->Get()->Issues.ToString(), "requires snapshots locking");
        UNIT_ASSERT(!rejected->Get()->SnapshotHandle);

        // Ordinary acquisition retains its existing locking-disabled behavior.
        runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1")), 0, true);
        const auto acquired = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Get()->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(!acquired->Get()->SnapshotHandle);
    }

    Y_UNIT_TEST(DuplicateAcquisitionDoesNotReturnAnUnregisteredHandle) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(true);
        TTenantTestRuntime runtime(MakeTenantTestConfig(false, 1), appConfig);
        StartSchemeCache(runtime);
        SimulateSleep(runtime, TDuration::Seconds(1));
        const auto service = MakeLongTxServiceID(runtime.GetNodeId(0));
        const auto sender = runtime.AllocateEdgeActor();
        const auto otherSender = runtime.AllocateEdgeActor();
        // Queue all requests before dispatch so they acquire the same version.
        runtime.Send(
            IEventHandle::Create(service, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1"), 0, 11), 0, true);
        runtime.Send(
            IEventHandle::Create(service, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1"), 0, 12), 0, true);
        runtime.Send(IEventHandle::Create(
                         service, otherSender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1"), 0, 13), 0, true);

        auto acquired = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        auto rejected = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
        auto other = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(otherSender);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Cookie, 11);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Cookie, 12);
        UNIT_ASSERT_VALUES_EQUAL(other->Cookie, 13);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Get()->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(acquired->Get()->SnapshotHandle);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(rejected->Get()->Issues.ToString(), "already registered");
        UNIT_ASSERT(!rejected->Get()->SnapshotHandle);
        UNIT_ASSERT_VALUES_EQUAL(other->Get()->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(other->Get()->SnapshotHandle);
        UNIT_ASSERT_VALUES_EQUAL(acquired->Get()->Snapshot, other->Get()->Snapshot);
        acquired->Get()->SnapshotHandle.Reset();
        UNIT_ASSERT(other->Get()->SnapshotHandle);
    }

    Y_UNIT_TEST(SnapshotHandlesFollowStorageLifetime) {
        TLocalSnapshotsStorage storage;
        const TRowVersion version(1000, 1);
        const TActorId sender(1, 0, 111, 0);
        TLocalSnapshotInfo first(version, sender, {});
        NKqp::TSnapshotHandle original(first.AliveFlag);
        UNIT_ASSERT(storage.Insert(std::move(first)));
        original.Reset();

        // Re-registration also replaces an inactive entry before maintenance removes it.
        TLocalSnapshotInfo replacement(version, sender, {});
        NKqp::TSnapshotHandle current(replacement.AliveFlag);
        UNIT_ASSERT(storage.Insert(std::move(replacement)));
        UNIT_ASSERT(current);
        original.Reset();
        UNIT_ASSERT(current);

        TLocalSnapshotInfo otherInfo(version.Next(), sender, {});
        NKqp::TSnapshotHandle other(otherInfo.AliveFlag);
        UNIT_ASSERT(storage.Insert(std::move(otherInfo)));
        storage.Clear();
        UNIT_ASSERT(!current);
        UNIT_ASSERT(!other);
        const auto view = storage.ViewPromotedUpToStep(Max<ui64>());
        UNIT_ASSERT(view.begin() == view.end());

        TLocalSnapshotInfo restoredInfo(version, sender, {});
        NKqp::TSnapshotHandle restored(restoredInfo.AliveFlag);
        UNIT_ASSERT(storage.Insert(std::move(restoredInfo)));
        current.Reset();
        other.Reset();
        UNIT_ASSERT(restored);
    }

    void RunSimpleSnapshotsTest(
        size_t nodesCount, bool hasTable, bool manySnapshots = false, bool explicitVersion = false) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(true);
        appConfig.MutableLongTxServiceConfig()->SetInsideDataCenterExchangeFanOut(2);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsExchangeIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsRegistryUpdateIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(5);
        appConfig.MutableLongTxServiceConfig()->SetMaxRemoteSnapshots(10);

        TTenantTestRuntime runtime(MakeTenantTestConfig(false, nodesCount), appConfig);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        for (size_t node = 0; node < nodesCount; ++node) {
            UNIT_ASSERT(!runtime.GetAppData(node).SnapshotRegistryHolder->Get());
        }

        auto service1 = MakeLongTxServiceID(runtime.GetNodeId(0));

        // Once the registry is materialized, OldestCollectionTime must be a real, recent instant:
        // the local node counts as now, remote nodes contribute their propagated collection times.
        const auto assertFreshOldestCollectionTime = [&](const auto& registry) {
            const TInstant oldest = registry->GetOldestCollectionTime();
            UNIT_ASSERT(oldest > TInstant::Zero());
            UNIT_ASSERT(oldest <= runtime.GetCurrentTime());
            return oldest;
        };

        // Sleep a little, so there's at least one plan step generated
        SimulateSleep(runtime, TDuration::Seconds(1));

        const ::NKikimr::TTableId table(0, 1);
        const ::NKikimr::TTableId tableWithSchema(table.PathId, 100500);
        const ::NKikimr::TTableId tableWithSysView(table.PathId, "some_sys_view");
        const ::NKikimr::TTableId otherTable(0, 2);

        // Send acquire read snapshots for node 1
        TVector<TActorId> snapshotSenders;
        TVector<NKqp::TSnapshotHandle> handles;
        TVector<TRowVersion> snapshots;
        const ui32 snapshotsCount = manySnapshots ? 12 : 1;
        for (ui32 i = 0; i < snapshotsCount; ++i) {
            const TActorId sender = runtime.AllocateEdgeActor(0);
            snapshotSenders.emplace_back(sender);
            auto request = THolder(NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>(
                "/dc-1", hasTable ? TVector<::NKikimr::TTableId>{ table } : TVector<::NKikimr::TTableId>{}));
            const TRowVersion requestedVersion(runtime.GetCurrentTime().MilliSeconds(), 123);
            if (explicitVersion) {
                request->Snapshot = requestedVersion;
            }
            runtime.Send(IEventHandle::Create(service1, sender, request.Release()), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            handles.emplace_back(std::move(msg->SnapshotHandle));
            snapshots.emplace_back(msg->Snapshot);
            if (explicitVersion) {
                UNIT_ASSERT_VALUES_EQUAL(msg->Snapshot, requestedVersion);
                // A duplicate must not hand out an unregistered handle or release the existing one
                runtime.Send(IEventHandle::Create(service1, sender, NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1",
                                                                    TVector<NKikimr::TTableId>{ table }, requestedVersion)), 0, true);
                const auto duplicate =
                    runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(duplicate->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
            }
        }

        SimulateSleep(runtime, TDuration::Seconds(2));

        // snapshots have not been promoted yet
        for (size_t node = 0; node < nodesCount; ++node) {
            const auto& registry = runtime.GetAppData(node).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry);
            UNIT_ASSERT_VALUES_EQUAL(registry->GetBorder(), TRowVersion::Max());
            UNIT_ASSERT(registry->GetActiveSnapshots(table).empty());
            UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSchema).empty());
            UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSysView).empty());
            UNIT_ASSERT(registry->GetActiveSnapshots(otherTable).empty());
            for (const auto& snapshot : snapshots) {
                UNIT_ASSERT(!registry->HasSnapshot(table, snapshot));
                UNIT_ASSERT(!registry->HasSnapshot(tableWithSchema, snapshot));
                UNIT_ASSERT(!registry->HasSnapshot(tableWithSysView, snapshot));
                UNIT_ASSERT(!registry->HasSnapshot(otherTable, snapshot));
            }
        }

        SimulateSleep(runtime, TDuration::Seconds(10));

        // snapshots have been promoted
        TVector<TInstant> oldestAfterPromotion(nodesCount);
        for (size_t node = 0; node < nodesCount; ++node) {
            const auto& registry = runtime.GetAppData(node).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry);
            oldestAfterPromotion[node] = assertFreshOldestCollectionTime(registry);
            if (manySnapshots) {
                const TRowVersion expectedBorder = *std::min_element(snapshots.begin(), snapshots.end());
                UNIT_ASSERT_VALUES_EQUAL(registry->GetBorder(), expectedBorder);
                UNIT_ASSERT(registry->GetActiveSnapshots(table).empty());
                UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSchema).empty());
                UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSysView).empty());
                UNIT_ASSERT(registry->GetActiveSnapshots(otherTable).empty());
                for (const auto& snapshot : snapshots) {
                    UNIT_ASSERT(registry->HasSnapshot(table, snapshot));
                    UNIT_ASSERT(registry->HasSnapshot(tableWithSchema, snapshot));
                    UNIT_ASSERT(registry->HasSnapshot(tableWithSysView, snapshot));
                    UNIT_ASSERT(registry->HasSnapshot(otherTable, snapshot));
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(registry->GetBorder(), TRowVersion::Max());
                UNIT_ASSERT(registry->HasSnapshot(table, snapshots.front()));
                UNIT_ASSERT(registry->HasSnapshot(tableWithSchema, snapshots.front()));
                UNIT_ASSERT(registry->HasSnapshot(tableWithSysView, snapshots.front()));
                UNIT_ASSERT(registry->HasSnapshot(otherTable, snapshots.front()) == !hasTable);
                UNIT_ASSERT(registry->GetActiveSnapshots(table).contains(snapshots.front()));
                UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSchema).contains(snapshots.front()));
                UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSysView).contains(snapshots.front()));
                UNIT_ASSERT_VALUES_EQUAL(registry->GetActiveSnapshots(otherTable).contains(snapshots.front()), !hasTable);
            }

            UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->GetBorder() == (manySnapshots ? snapshots[10] : TRowVersion::Max()));
        }

        handles.clear();
        SimulateSleep(runtime, TDuration::Seconds(10));

        // snapshots have been deleted and the information about that is promoted already
        for (size_t node = 0; node < nodesCount; ++node) {
            const auto& registry = runtime.GetAppData(node).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry);
            // Freshness keeps advancing as exchange rounds continue, even after snapshots are gone.
            UNIT_ASSERT(assertFreshOldestCollectionTime(registry) > oldestAfterPromotion[node]);
            UNIT_ASSERT_VALUES_EQUAL(registry->GetBorder(), TRowVersion::Max());
            UNIT_ASSERT(registry->GetActiveSnapshots(table).empty());
            UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSchema).empty());
            UNIT_ASSERT(registry->GetActiveSnapshots(tableWithSysView).empty());
            UNIT_ASSERT(registry->GetActiveSnapshots(otherTable).empty());
            for (const auto& snapshot : snapshots) {
                UNIT_ASSERT(!registry->HasSnapshot(table, snapshot));
                UNIT_ASSERT(!registry->HasSnapshot(tableWithSchema, snapshot));
                UNIT_ASSERT(!registry->HasSnapshot(tableWithSysView, snapshot));
                UNIT_ASSERT(!registry->HasSnapshot(otherTable, snapshot));
            }

            UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->GetBorder() == TRowVersion::Max());
        }
    }

    Y_UNIT_TEST_TWIN(SimpleSnapshotsSingleNode, HasTable) {
        RunSimpleSnapshotsTest(1, HasTable);
    }

    Y_UNIT_TEST_TWIN(ExplicitSnapshotsManyNodes, HasTable) {
        RunSimpleSnapshotsTest(4, HasTable, false, true);
    }

    Y_UNIT_TEST_TWIN(SimpleSnapshotsManyNodes, HasTable) {
        RunSimpleSnapshotsTest(4, HasTable);
    }

    Y_UNIT_TEST_TWIN(SimpleSnapshotsSingleNodeManySnapshots, HasTable) {
        RunSimpleSnapshotsTest(1, HasTable, true);
    }

    Y_UNIT_TEST_TWIN(SimpleSnapshotsManyNodesManySnapshots, HasTable) {
        RunSimpleSnapshotsTest(4, HasTable, true);
    }

    Y_UNIT_TEST(SnapshotsLockingNetworkPartition) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(true);
        appConfig.MutableLongTxServiceConfig()->SetInsideDataCenterExchangeFanOut(3);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsExchangeIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsRegistryUpdateIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetPrefillTimeoutSeconds(10);

        const size_t nodeCount = 10;

        TTenantTestRuntime runtime(MakeTenantTestConfig(false, nodeCount), appConfig);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        THashMap<ui32, ui32> indexByNodeId;
        for (size_t i = 0; i < nodeCount; ++i) {
            indexByNodeId[runtime.GetNodeId(i)] = i;
            UNIT_ASSERT(runtime.GetNodeId(i) != 0);
        }

        // Sleep to allow nodes to discover each other
        SimulateSleep(runtime, TDuration::Seconds(2));

        const ::NKikimr::TTableId table(0, 1);

        ui32 rootNode = 0; 
        size_t dropCounter = 0;
        bool splitNetwork = false;
        auto grabFirst = [&](TAutoPtr<IEventHandle> &ev) -> auto {
            if (ev->GetTypeRewrite() == NKikimr::NLongTxService::TEvLongTxService::TEvCollectSnapshots::EventType
                || ev->GetTypeRewrite() == NKikimr::NLongTxService::TEvLongTxService::TEvPropagateSnapshots::EventType) {

                if (rootNode == 0) {
                    rootNode = ev->Sender.NodeId();
                }

                if (dropCounter == 0 && ev->Sender.NodeId() == rootNode && ev->Recipient.NodeId() != ev->Sender.NodeId()) {
                    ++dropCounter;
                    auto disconnectEv = NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(ev->Recipient.NodeId());
                    runtime.Send(IEventHandle::Create(ev->Sender, TActorId(), disconnectEv), indexByNodeId.at(ev->Sender.NodeId()), true);
                    return TTestActorRuntime::EEventAction::DROP;
                }

                if (splitNetwork && ev->Recipient.NodeId() != ev->Sender.NodeId()) {
                    if ((indexByNodeId.at(ev->Recipient.NodeId()) < (nodeCount / 2)) != (indexByNodeId.at(ev->Sender.NodeId()) < (nodeCount / 2))) {
                        ++dropCounter;
                        auto disconnectEv = NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(ev->Recipient.NodeId());
                        runtime.Send(IEventHandle::Create(ev->Sender, TActorId(), disconnectEv), indexByNodeId.at(ev->Sender.NodeId()), true);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        auto saveObserver = runtime.SetObserverFunc(grabFirst);
        Y_DEFER {
            runtime.SetObserverFunc(saveObserver);
        };

        // Create a snapshot on node 1
        NKqp::TSnapshotHandle handle1;
        TRowVersion snapshot1;
        {
            auto sender1 = runtime.AllocateEdgeActor(0);
            auto service1 = MakeLongTxServiceID(runtime.GetNodeId(0));
            runtime.Send(
                IEventHandle::Create(service1, sender1,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{table})),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender1);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            handle1 = std::move(msg->SnapshotHandle);
            snapshot1 = msg->Snapshot;
        }

        SimulateSleep(runtime, TDuration::Seconds(5));

        UNIT_ASSERT(dropCounter == 1); // retry
        for (size_t i = 0; i < nodeCount; ++i) {
            UNIT_ASSERT(runtime.GetAppData(i).SnapshotRegistryHolder->Get()->HasSnapshot(table, snapshot1));
        }

        splitNetwork = true;

        // Create a snapshot at rootNode 
        NKqp::TSnapshotHandle handle2;
        TRowVersion snapshot2;
        {
            auto sender2 = runtime.AllocateEdgeActor(indexByNodeId.at(rootNode));
            auto service2 = MakeLongTxServiceID(rootNode);
            runtime.Send(
                IEventHandle::Create(service2, sender2,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{table})),
                indexByNodeId.at(rootNode), true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            handle2 = std::move(msg->SnapshotHandle);
            snapshot2 = msg->Snapshot;
        }

        SimulateSleep(runtime, TDuration::Seconds(5));

        UNIT_ASSERT(dropCounter > 1);
        for (size_t i = 0; i < nodeCount / 2; ++i) {
            UNIT_ASSERT(runtime.GetAppData(i).SnapshotRegistryHolder->Get()->HasSnapshot(table, snapshot2)
                    == runtime.GetAppData(0).SnapshotRegistryHolder->Get()->HasSnapshot(table, snapshot2));
        }
        for (size_t i = nodeCount / 2; i < nodeCount; ++i) {
            UNIT_ASSERT(runtime.GetAppData(i).SnapshotRegistryHolder->Get()->HasSnapshot(table, snapshot2)
                    != runtime.GetAppData(0).SnapshotRegistryHolder->Get()->HasSnapshot(table, snapshot2));
        }
    }

    Y_UNIT_TEST(SnapshotsLockingOverflow) {
        const ui32 nodesCount = 2;
        const ::NKikimr::TTableId table(0, 1);
        const ::NKikimr::TTableId otherTable(0, 2);

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(true);
        appConfig.MutableLongTxServiceConfig()->SetInsideDataCenterExchangeFanOut(2);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsExchangeIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsRegistryUpdateIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetMaxRemoteSnapshots(3);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(1);

        TTenantTestRuntime runtime(MakeTenantTestConfig(false, nodesCount), appConfig);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        auto sender1 = runtime.AllocateEdgeActor(0);
        auto service1 = MakeLongTxServiceID(runtime.GetNodeId(0));

        SimulateSleep(runtime, TDuration::Seconds(1));

        std::vector<NKqp::TSnapshotHandle> handles;
        std::vector<TRowVersion> snapshots;
        
        for (size_t i = 0; i < 10; ++i) {
            runtime.Send(
                IEventHandle::Create(service1, sender1,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{table})),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender1);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT(snapshots.empty() || msg->Snapshot != snapshots.back());

            handles.emplace_back(std::move(msg->SnapshotHandle));
            snapshots.emplace_back(msg->Snapshot);

            SimulateSleep(runtime, TDuration::Seconds(1));
        }

        SimulateSleep(runtime, TDuration::Seconds(3));


        for (size_t node = 0; node < nodesCount; ++node) {
            for (size_t index = 0; index < snapshots.size(); ++index) {
                const auto& snapshot = snapshots[index];
                UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->HasSnapshot(table, snapshot));
                UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->HasSnapshot(otherTable, snapshot) == (index >= 3));
            }

            UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->GetBorder() == snapshots[3]);

            UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->GetActiveSnapshots(table).size() == 3);
            UNIT_ASSERT(runtime.GetAppData(node).SnapshotRegistryHolder->Get()->GetActiveSnapshots(otherTable).size() == 0);
        }
    }

    Y_UNIT_TEST(SnapshotsLockingFeatureFlag) {
        const ui32 nodesCount = 2;
        const ::NKikimr::TTableId table(0, 1);

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(false);
        appConfig.MutableLongTxServiceConfig()->SetInsideDataCenterExchangeFanOut(2);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsExchangeIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsRegistryUpdateIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetMaxRemoteSnapshots(3);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(1);

        TTenantTestRuntime runtime(MakeTenantTestConfig(false, nodesCount), appConfig);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        SimulateSleep(runtime, TDuration::Seconds(1));

        auto sender0 = runtime.AllocateEdgeActor(0);
        auto service0 = MakeLongTxServiceID(runtime.GetNodeId(0));

        NKqp::TSnapshotHandle handle1;
        TRowVersion snapshot1;
        {
            runtime.Send(
                IEventHandle::Create(service0, sender0,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{table})),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender0);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            handle1 = std::move(msg->SnapshotHandle);
            snapshot1 = msg->Snapshot;
        }

        SimulateSleep(runtime, TDuration::Seconds(3));

        {
            UNIT_ASSERT(runtime.GetAppData(0).SnapshotRegistryHolder->Get().get() == nullptr);
            UNIT_ASSERT(runtime.GetAppData(1).SnapshotRegistryHolder->Get().get() == nullptr);
        }
        runtime.GetAppData(0).FeatureFlags.SetEnableSnapshotsLocking(true);
        runtime.GetAppData(1).FeatureFlags.SetEnableSnapshotsLocking(true);

        SimulateSleep(runtime, TDuration::Seconds(2));

        NKqp::TSnapshotHandle handle2;
        TRowVersion snapshot2;
        {
            runtime.Send(
                IEventHandle::Create(service0, sender0,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{table})),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender0);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            handle2 = std::move(msg->SnapshotHandle);
            snapshot2 = msg->Snapshot;
        }

        SimulateSleep(runtime, TDuration::Seconds(3));

        {
            const auto& registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(!registry->HasSnapshot(table, snapshot1));
            UNIT_ASSERT(registry->HasSnapshot(table, snapshot2));
        }
        {
            const auto& registry = runtime.GetAppData(1).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(!registry->HasSnapshot(table, snapshot1));
            UNIT_ASSERT(registry->HasSnapshot(table, snapshot2));
        }

        runtime.GetAppData(0).FeatureFlags.SetEnableSnapshotsLocking(false);
        runtime.GetAppData(1).FeatureFlags.SetEnableSnapshotsLocking(false);

        SimulateSleep(runtime, TDuration::Seconds(2));

        {
            UNIT_ASSERT(runtime.GetAppData(0).SnapshotRegistryHolder->Get().get() == nullptr);
            UNIT_ASSERT(runtime.GetAppData(1).SnapshotRegistryHolder->Get().get() == nullptr);
        }
    }

    Y_UNIT_TEST(SnapshotsLockingPrefill) {
        const ui32 nodesCount = 2;
        const ::NKikimr::TTableId table(0, 1);

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(false);
        appConfig.MutableLongTxServiceConfig()->SetInsideDataCenterExchangeFanOut(2);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsExchangeIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsRegistryUpdateIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetMaxRemoteSnapshots(3);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(1);

        TTenantTestRuntime runtime(MakeTenantTestConfig(false, nodesCount), appConfig);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        SimulateSleep(runtime, TDuration::Seconds(1));

        bool prefillNotEmpty = false;
        bool blockPropagation = true;
        std::vector<TAutoPtr<IEventHandle>> captured;

        auto observer = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            switch (ev->GetTypeRewrite()) {
                case TEvLongTxService::TEvCollectSnapshots::EventType:
                case TEvLongTxService::TEvPropagateSnapshots::EventType:
                    if (blockPropagation && ev->Sender.NodeId() != ev->Recipient.NodeId()) {
                        captured.push_back(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    } else {
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }
                case TEvLongTxService::TEvRemoteSnapshotsPrefillResult::EventType: {
                    auto& record = ev->Get<TEvLongTxService::TEvRemoteSnapshotsPrefillResult>()->Record;
                    if (record.GetSnapshots().SnapshotsSize() > 0) {
                        prefillNotEmpty = true;
                    }
                    break;
                }                
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        auto saveObserver = runtime.SetObserverFunc(observer);
        Y_DEFER {
            runtime.SetObserverFunc(saveObserver);
        };

        {
            UNIT_ASSERT(runtime.GetAppData(0).SnapshotRegistryHolder->Get().get() == nullptr);
            UNIT_ASSERT(runtime.GetAppData(1).SnapshotRegistryHolder->Get().get() == nullptr);
        }
        runtime.GetAppData(0).FeatureFlags.SetEnableSnapshotsLocking(true);

        SimulateSleep(runtime, TDuration::Seconds(2));

        auto sender0 = runtime.AllocateEdgeActor(0);
        auto service0 = MakeLongTxServiceID(runtime.GetNodeId(0));

        NKqp::TSnapshotHandle handle2;
        TRowVersion snapshot2;
        {
            runtime.Send(
                IEventHandle::Create(service0, sender0,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{table})),
                0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender0);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            handle2 = std::move(msg->SnapshotHandle);
            snapshot2 = msg->Snapshot;
        }

        SimulateSleep(runtime, TDuration::Seconds(3));

        {
            const auto& registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(registry->HasSnapshot(table, snapshot2));
        }
        {
            const auto& registry = runtime.GetAppData(1).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(!registry.get());
        }

        UNIT_ASSERT(!prefillNotEmpty);

        runtime.GetAppData(1).FeatureFlags.SetEnableSnapshotsLocking(true);

        SimulateSleep(runtime, TDuration::Seconds(2));

        UNIT_ASSERT(prefillNotEmpty);
        
        {
            const auto& registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(registry->HasSnapshot(table, snapshot2));
        }
        {
            const auto& registry = runtime.GetAppData(1).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(registry->HasSnapshot(table, snapshot2));
        }

        handle2.Reset();

        SimulateSleep(runtime, TDuration::Seconds(2));

        {
            const auto& registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(!registry->HasSnapshot(table, snapshot2));
        }
        {
            const auto& registry = runtime.GetAppData(1).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(registry->HasSnapshot(table, snapshot2));
        }

        blockPropagation = false;
        for (auto& ev : captured) {
            runtime.Send(ev.Release());
        }

        SimulateSleep(runtime, TDuration::Seconds(2));

        {
            const auto& registry = runtime.GetAppData(0).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(!registry->HasSnapshot(table, snapshot2));
        }
        {
            const auto& registry = runtime.GetAppData(1).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(!registry->HasSnapshot(table, snapshot2));
        }
    }

    // Prefill must not let a node re-adopt its OWN snapshots that a peer still remembers. Both nodes take
    // a snapshot and exchange, so node 0 ends up holding node 1's snapshot. Node 1 is then "restarted" (its
    // local snapshot is gone) and prefills from node 0, whose response still echoes node 1's old snapshot
    // back. Node 1 must drop it (RemoteSnapshotsStorage tracks other nodes only) and keep a real freshness.
    // A broken filter would store node 1's own snapshot under its own node id with a Zero collection time,
    // which both resurrects the snapshot and collapses OldestCollectionTime to Zero.
    Y_UNIT_TEST(PrefillSkipsSelfSnapshots) {
        const ui32 nodesCount = 2;
        // Per-node tables: HasSnapshot keys off (table, version), so giving each node its own table lets us
        // tell node 1's own snapshot apart from node 0's even when both land on the same coordinator step.
        const ::NKikimr::TTableId table0(0, 1);
        const ::NKikimr::TTableId table1(0, 2);

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSnapshotsLocking(true);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsExchangeIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetSnapshotsRegistryUpdateIntervalSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetLocalSnapshotPromotionTimeSeconds(1);
        appConfig.MutableLongTxServiceConfig()->SetMaxRemoteSnapshots(10);
        // Keep node 0's copy of node 1's snapshot alive across node 1's brief restart.
        appConfig.MutableLongTxServiceConfig()->SetUnavailableNodeSnapshotsExpirationTimeSeconds(1000);

        TTenantTestRuntime runtime(MakeTenantTestConfig(false, nodesCount), appConfig);
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);
        StartSchemeCache(runtime);

        bool blockPropagation = false;
        bool prefillNotEmpty = false;
        auto observer = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            switch (ev->GetTypeRewrite()) {
                case TEvLongTxService::TEvCollectSnapshots::EventType:
                case TEvLongTxService::TEvPropagateSnapshots::EventType:
                    if (blockPropagation && ev->Sender.NodeId() != ev->Recipient.NodeId()) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                case TEvLongTxService::TEvRemoteSnapshotsPrefillResult::EventType:
                    if (ev->Get<TEvLongTxService::TEvRemoteSnapshotsPrefillResult>()->Record.GetSnapshots().SnapshotsSize() > 0) {
                        prefillNotEmpty = true;
                    }
                    break;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        auto saveObserver = runtime.SetObserverFunc(observer);
        Y_DEFER {
            runtime.SetObserverFunc(saveObserver);
        };

        SimulateSleep(runtime, TDuration::Seconds(1));

        // Acquire a snapshot on each node, each against its own table.
        const auto acquire = [&](ui32 nodeIdx, const ::NKikimr::TTableId& tableId) {
            const auto sender = runtime.AllocateEdgeActor(nodeIdx);
            const auto service = MakeLongTxServiceID(runtime.GetNodeId(nodeIdx));
            runtime.Send(
                IEventHandle::Create(service, sender,
                    NActors::NewEvent<TEvLongTxService::TEvAcquireReadSnapshot>("/dc-1", TVector<NKikimr::TTableId>{tableId})),
                nodeIdx, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvAcquireReadSnapshotResult>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, Ydb::StatusIds::SUCCESS);
            return std::make_pair(std::move(msg->SnapshotHandle), msg->Snapshot);
        };
        auto [handle0, snapshot0] = acquire(0, table0);
        auto [handle1, snapshot1] = acquire(1, table1);

        // Let both nodes promote and exchange, so node 0's RemoteSnapshotsStorage learns node 1's snapshot.
        SimulateSleep(runtime, TDuration::Seconds(5));
        for (ui32 node = 0; node < nodesCount; ++node) {
            const auto& registry = runtime.GetAppData(node).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(registry->HasSnapshot(table0, snapshot0));
            UNIT_ASSERT(registry->HasSnapshot(table1, snapshot1));
        }

        // From now on prefill is the only channel for node 1, so the self-filter we test is prefill's own.
        blockPropagation = true;
        prefillNotEmpty = false;

        // Restart node 1's snapshot subsystem via the feature flag: disabling clears its storages and
        // poisons its exchanger, re-enabling spawns a fresh one that (with propagation blocked) can only
        // repopulate via prefill from node 0.
        runtime.GetAppData(1).FeatureFlags.SetEnableSnapshotsLocking(false);
        SimulateSleep(runtime, TDuration::Seconds(2));
        UNIT_ASSERT(!runtime.GetAppData(1).SnapshotRegistryHolder->Get().get());
        // Sanity: node 0 still remembers node 1's snapshot, so it will echo it back during prefill.
        UNIT_ASSERT(runtime.GetAppData(0).SnapshotRegistryHolder->Get()->HasSnapshot(table1, snapshot1));

        runtime.GetAppData(1).FeatureFlags.SetEnableSnapshotsLocking(true);
        SimulateSleep(runtime, TDuration::Seconds(2));

        {
            const auto& registry = runtime.GetAppData(1).SnapshotRegistryHolder->Get();
            UNIT_ASSERT(registry.get());
            UNIT_ASSERT(prefillNotEmpty);
            // node 0's snapshot is genuinely remote to node 1 => kept.
            UNIT_ASSERT(registry->HasSnapshot(table0, snapshot0));
            // node 1's own snapshot, echoed back by node 0's stale copy, must be filtered out: its local
            // copy is gone after the restart and RemoteSnapshotsStorage only tracks other nodes.
            UNIT_ASSERT(!registry->HasSnapshot(table1, snapshot1));
            // And freshness stays a real instant; a broken self-filter would collapse it to Zero.
            UNIT_ASSERT(registry->GetOldestCollectionTime() > TInstant::Zero());
        }
    }

} // Y_UNIT_TEST_SUITE(LongTxService)

Y_UNIT_TEST_SUITE(SnapshotsMonPage) {

    // Renders local/remote storages and the registry input without any actor infrastructure:
    // the page logic must be deterministic and only depend on the storages content.
    Y_UNIT_TEST(RenderSnapshotsMonPage) {
        const TInstant now = TInstant::MilliSeconds(10'000'000);
        const TDuration promotionTime = TDuration::Seconds(10);
        const TRowVersion border(8'500'000, 42);

        const NActors::TActorId localSessionActor(1, 0, 111, 0);
        const NActors::TActorId remoteSessionActor(2, 0, 222, 0);
        const TVector<::NKikimr::TTableId> tables{::NKikimr::TTableId(0, 1)};

        TLocalSnapshotsStorage localStorage;
        {
            // Promoted (below cutoff) and below border: must be listed as registry input.
            localStorage.Insert(TLocalSnapshotInfo(TRowVersion(8'000'000, 1), localSessionActor, tables,
                "ydb://session/3?node_id=1&id=abc"));
            // Too fresh for promotion: must not be listed.
            localStorage.Insert(TLocalSnapshotInfo(TRowVersion(9'999'000, 2), localSessionActor, tables));
            // Dead alive flag: must not be listed.
            TLocalSnapshotInfo deadSnapshot(TRowVersion(7'000'000, 3), localSessionActor, tables);
            const auto aliveFlag = deadSnapshot.AliveFlag;
            localStorage.Insert(std::move(deadSnapshot));
            aliveFlag->store(false);
        }

        TRemoteSnapshotsStorage remoteStorage;
        {
            TVector<TRemoteSnapshotInfo> remoteSnapshots;
            remoteSnapshots.emplace_back(TRowVersion(7'500'000, 4), remoteSessionActor, tables);
            THashMap<ui32, TInstant> nodeIdToCollectionTime{{remoteSessionActor.NodeId(), now - TDuration::Seconds(5)}};
            remoteStorage.Init(remoteSnapshots, nodeIdToCollectionTime);
            remoteStorage.UpdateBorder(border);
        }

        {
            const TString page = RenderSnapshotsMonPage(localStorage, promotionTime, remoteStorage, now, TInstant(), nullptr);

            // Summary contains the border.
            UNIT_ASSERT_STRING_CONTAINS(page, "Snapshots border: [Step 8500000, TxId 42]");
            UNIT_ASSERT_STRING_CONTAINS(page, "Remote snapshots storage ready: true");
            // Registry has never been built at this point.
            UNIT_ASSERT_STRING_CONTAINS(page, "Last registry build time: (registry has not been built)");
            UNIT_ASSERT_STRING_CONTAINS(page, "(not built)");

            // Local: only the promoted and alive snapshot is listed, marked as registry input.
            UNIT_ASSERT_STRING_CONTAINS(page, "Snapshot [Step 8000000, TxId 1]");
            UNIT_ASSERT_STRING_CONTAINS(page, "[registry input]");
            UNIT_ASSERT_STRING_CONTAINS(page, "Total: 1");
            UNIT_ASSERT(page.find("Step 9999000") == TString::npos);
            UNIT_ASSERT(page.find("Step 7000000") == TString::npos);

            // Remote: node collection time and its snapshot.
            UNIT_ASSERT_STRING_CONTAINS(page, "Node 2 CollectionTime");
            UNIT_ASSERT_STRING_CONTAINS(page, "Snapshot [Step 7500000, TxId 4]");

            // Registry input on the next maintenance: local and remote snapshots below border.
            UNIT_ASSERT_STRING_CONTAINS(page, "[local]");
            UNIT_ASSERT_STRING_CONTAINS(page, "[remote]");
            UNIT_ASSERT_STRING_CONTAINS(page, "Registry input on the next maintenance (promoted local + all remote snapshots below border)");
            UNIT_ASSERT_STRING_CONTAINS(page, "Total: 2");

            // Only the two local entries (storage and registry input) carry the query session.
            size_t sessionCount = 0;
            TStringBuf rest(page), line;
            while (rest.NextTok('\n', line)) {
                if (line.Contains(" SessionId ")) {
                    UNIT_ASSERT_STRING_CONTAINS(line, "Snapshot [Step 8000000, TxId 1]");
                    UNIT_ASSERT_STRING_CONTAINS(line, " SessionId ydb://session/3?node_id=1&amp;id=abc");
                    ++sessionCount;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(sessionCount, 2u);
        }

        {
            auto registryBuilder = CreateImmutableSnapshotRegistryBuilder();
            registryBuilder->SetSnapshotBorder(border);
            registryBuilder->SetOldestCollectionTime(now - TDuration::Seconds(5));
            registryBuilder->AddSnapshot(tables, TRowVersion(8'000'000, 1));
            registryBuilder->AddSnapshot(tables, TRowVersion(7'500'000, 4));
            const auto registry = std::move(*registryBuilder).Build();

            const TInstant lastRegistryBuildTime = now - TDuration::Seconds(1);
            const TString page = RenderSnapshotsMonPage(localStorage, promotionTime, remoteStorage, now, lastRegistryBuildTime, registry.get());

            UNIT_ASSERT_STRING_CONTAINS(page, "Last registry build time:");
            UNIT_ASSERT_STRING_CONTAINS(page, "Current registry:");
            UNIT_ASSERT_STRING_CONTAINS(page, "Border [Step 8500000, TxId 42]");
            UNIT_ASSERT_STRING_CONTAINS(page, "OldestCollectionTime");
        }
    }
} // Y_UNIT_TEST_SUITE(SnapshotsMonPage)

Y_UNIT_TEST_SUITE(LockWaitGraph) {

    namespace {

    struct TLockHolder {
        TLockHandle Handle;
        TLockInfo Info;

        explicit TLockHolder(TLockHandle handle)
            : Handle(std::move(handle))
            , Info(Handle.GetLockId(), Handle.GetLockNodeId())
        {}
    };

    TString GetWaitGraphString(TTestActorRuntime& runtime, size_t nodeIdx) {
        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        auto sender = runtime.AllocateEdgeActor(nodeIdx);
        runtime.Send(
            MakeLongTxServiceID(nodeId),
            sender,
            new TEvLongTxService::TEvGetLockWaitGraph,
            nodeIdx);
        auto result = runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvGetLockWaitGraphResult>(sender);
        TVector<std::pair<ui64, ui64>> edges;
        for (const auto& edge : result->Get()->WaitEdges) {
            edges.emplace_back(edge.Awaiter.LockId, edge.Blocker.LockId);
        }
        std::sort(edges.begin(), edges.end());

        TStringBuilder sb;
        for (auto& [a, b] : edges) {
            sb << a << " -> " << b << "\n";
        }
        return sb;
    }

    class TMockDatashard {
    public:
        TMockDatashard(TTestActorRuntime& runtime, size_t nodeIdx)
            : Runtime(runtime)
            , NodeIdx(nodeIdx)
            , ActorId(Runtime.AllocateEdgeActor(nodeIdx))
        {}

        void AddLock(const TLockInfo& lock) {
            const bool inserted = WaitGraph.try_emplace(lock).second;
            if (inserted) {
                SendToLongTx(new TEvLongTxService::TEvSubscribeLock(lock.LockId, lock.LockNodeId));

                auto responseEv = Runtime.GrabEdgeEventRethrow<TEvLongTxService::TEvLockStatus>(ActorId);
                auto& response = responseEv->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(response.GetLockId(), lock.LockId);
                UNIT_ASSERT_VALUES_EQUAL(response.GetLockNode(), lock.LockNodeId);
                UNIT_ASSERT_VALUES_EQUAL(
                    response.GetStatus(), NKikimrLongTxService::TEvLockStatus::STATUS_SUBSCRIBED);
            }
        }

        // Returns request id.
        ui64 AddWait(const TLockInfo& awaiter, const TLockInfo& blocker) {
            Y_ENSURE(WaitGraph.contains(awaiter));
            Y_ENSURE(WaitGraph.contains(blocker));

            const ui64 reqId = ++LastRequestId;
            Y_ENSURE(WaitGraph[awaiter].emplace(reqId, blocker).second);
            SendToLongTx(NActors::NewEvent<TEvLongTxService::TEvWaitingLockAdd>(reqId, awaiter, blocker));
            return reqId;
        }

        void RemoveWait(const TLockInfo& awaiter, ui64 reqId) {
            Y_ENSURE(WaitGraph.contains(awaiter));
            auto& edges = WaitGraph[awaiter];
            Y_ENSURE(edges.contains(reqId));
            edges.erase(reqId);
            SendToLongTx(NActors::NewEvent<TEvLongTxService::TEvWaitingLockRemove>(reqId));
        }

        template<class TEvent>
        typename TEvent::TPtr GrabEvent(TDuration simTimeout = TDuration::Max()) {
            return Runtime.GrabEdgeEventRethrow<TEvent>(ActorId, simTimeout);
        }

        ~TMockDatashard() {
            for (const auto& [lock, edges] : WaitGraph) {
                for (const auto& [reqId, blocker] : edges) {
                    SendToLongTx(NActors::NewEvent<TEvLongTxService::TEvWaitingLockRemove>(reqId));
                }
            }
        }

    private:
        void SendToLongTx(TAutoPtr<IEventBase> ev) {
            Runtime.Send(MakeLongTxServiceID(Runtime.GetNodeId(NodeIdx)), ActorId, ev, NodeIdx, true);
        }

    private:
        struct TLockInfoHash {
            ui64 operator()(const TLockInfo& li) const {
                return CombineHashes(std::hash<ui64>{}(li.LockId), std::hash<ui32>{}(li.LockNodeId));
            }
        };

        TTestActorRuntime& Runtime;
        const size_t NodeIdx;
        TActorId ActorId;
        THashMap<TLockInfo, THashMap<ui64, TLockInfo>, TLockInfoHash> WaitGraph;
        ui64 LastRequestId = 0;
    };

    }

    // Test simple wait graph updates when locks and wait edges are added/removed.
    Y_UNIT_TEST(SimpleAddDelete) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(true, 2));
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);

        // Add some locks and wait edges.

        TLockHolder lock1(TLockHandle(123, runtime.GetActorSystem(0)));
        TLockHolder lock2(TLockHandle(234, runtime.GetActorSystem(0)));
        TLockHolder lock3(TLockHandle(345, runtime.GetActorSystem(0)));
        TLockHolder lock4(TLockHandle(456, runtime.GetActorSystem(0)));

        TMockDatashard ds(runtime, /*nodeIdx=*/1);

        ds.AddLock(lock1.Info);
        ds.AddLock(lock2.Info);
        ds.AddLock(lock3.Info);
        ds.AddLock(lock4.Info);

        ds.AddWait(lock4.Info, lock1.Info);
        ds.AddWait(lock4.Info, lock2.Info);
        const auto reqId3 = ds.AddWait(lock4.Info, lock3.Info);
        runtime.SimulateSleep(TDuration::MilliSeconds(50));
        UNIT_ASSERT_VALUES_EQUAL(
            GetWaitGraphString(runtime, 0),
            "456 -> 123\n"
            "456 -> 234\n"
            "456 -> 345\n");

        // Delete a single edge.

        ds.RemoveWait(lock4.Info, reqId3);
        runtime.SimulateSleep(TDuration::MilliSeconds(50));
        UNIT_ASSERT_VALUES_EQUAL(
            GetWaitGraphString(runtime, 0),
            "456 -> 123\n"
            "456 -> 234\n");

        // Delete the awaiter. Edges should be cleaned up automatically.

        lock4.Handle.Reset();
        runtime.SimulateSleep(TDuration::MilliSeconds(50));
        UNIT_ASSERT_VALUES_EQUAL(
            GetWaitGraphString(runtime, 1),
            "");
    }

    // Test that wait edges are correctly propagated across a node chain.
    Y_UNIT_TEST(NodeChain) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(true, 5));
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);

        TLockHolder lock1(TLockHandle(123, runtime.GetActorSystem(0)));
        TLockHolder lock2(TLockHandle(234, runtime.GetActorSystem(1)));
        TLockHolder lock3(TLockHandle(345, runtime.GetActorSystem(3)));
        TLockHolder lock4(TLockHandle(456, runtime.GetActorSystem(4)));

        TMockDatashard ds1(runtime, /*nodeIdx=*/0);
        TMockDatashard ds2(runtime, /*nodeIdx=*/2);
        TMockDatashard ds3(runtime, /*nodeIdx=*/4);

        ds1.AddLock(lock1.Info);
        ds1.AddLock(lock2.Info);
        ds1.AddWait(lock1.Info, lock2.Info);

        ds3.AddLock(lock3.Info);
        ds3.AddLock(lock4.Info);
        ds3.AddWait(lock3.Info, lock4.Info);

        ds2.AddLock(lock2.Info);
        ds2.AddLock(lock3.Info);
        ds2.AddWait(lock2.Info, lock3.Info);

        // Check that the wait chain is correctly propagated back to the first datashard.
        runtime.SimulateSleep(TDuration::MilliSeconds(50));
        UNIT_ASSERT_VALUES_EQUAL(
            GetWaitGraphString(runtime, /*nodeIdx=*/0),
            "123 -> 234\n"
            "234 -> 345\n"
            "345 -> 456\n");
    }

    // Test that a wait graph cycle is correctly propagated across a 4-node cluster.
    Y_UNIT_TEST(DistributedWaitCycle) {
        TTenantTestRuntime runtime(MakeTenantTestConfig(true, 4));
        runtime.SetLogPriority(NKikimrServices::LONG_TX_SERVICE, NLog::PRI_DEBUG);

        TLockHolder lock1(TLockHandle(123, runtime.GetActorSystem(0), TInstant::Seconds(123456)));
        TLockHolder lock2(TLockHandle(234, runtime.GetActorSystem(1), TInstant::Seconds(234567)));

        TMockDatashard ds1(runtime, /*nodeIdx=*/2);
        TMockDatashard ds2(runtime, /*nodeIdx=*/3);

        // Add a cycle to the wait graph with edges and nodes residing on different nodes.

        ds1.AddLock(lock1.Info);
        ds2.AddLock(lock2.Info);

        ds1.AddLock(lock2.Info);
        const auto reqId = ds1.AddWait(lock2.Info, lock1.Info);

        ds2.AddLock(lock1.Info);
        ds2.AddWait(lock1.Info, lock2.Info);

        // Check that the wait graph is correctly instantiated on all nodes.
        runtime.SimulateSleep(TDuration::MilliSeconds(50));
        for (size_t nodeIdx = 0; nodeIdx < runtime.GetNodeCount(); ++nodeIdx) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                GetWaitGraphString(runtime, nodeIdx),
                "123 -> 234\n"
                "234 -> 123\n",
                "with nodeIdx: " << nodeIdx);
        }

        auto deadlockEv = ds1.GrabEvent<TEvLongTxService::TEvWaitingLockDeadlock>();
        UNIT_ASSERT_VALUES_EQUAL(deadlockEv->Get()->RequestId, reqId);

        // Break the deadlock and check that the removal is correctly propagated.
        ds1.RemoveWait(lock2.Info, reqId);
        runtime.SimulateSleep(TDuration::MilliSeconds(50));
        for (size_t nodeIdx = 0; nodeIdx < runtime.GetNodeCount(); ++nodeIdx) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                GetWaitGraphString(runtime, nodeIdx),
                "123 -> 234\n",
                "with nodeIdx: " << nodeIdx);
        }
    }
} // Y_UNIT_TEST_SUITE(LockWaitGraph)

} // namespace NLongTxService
} // namespace NKikimr
