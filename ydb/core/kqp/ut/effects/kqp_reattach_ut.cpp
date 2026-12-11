#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/base/tablet_pipecache.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/scope.h>


namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(KqpReattach) {

    Y_UNIT_TEST(ReattachDeliveryProblem) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(false);

        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
        
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        Y_UNUSED(runtime);

        {
            const TString query(Q1_(R"(
                UPSERT INTO `/Root/TwoShard` (Key, Value1) VALUES (1u, 'value'), (4000000001u, 'value');
            )"));

            std::vector<std::unique_ptr<IEventHandle>> requests;

            TActorId writeActor;
            ui64 tablet = 0;
            ui64 txId = 0;
            
            auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                if (tablet == 0 && ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    auto* msg = ev->Get<NEvents::TDataEvents::TEvWriteResult>();

                    writeActor = ev->Recipient;
                    tablet = msg->Record.GetOrigin();
                    txId = msg->Record.GetTxId();

                    return TTestActorRuntime::EEventAction::PROCESS;
                } else if (ev->GetTypeRewrite() == TEvTxProxy::TEvProposeTransaction::EventType) {
                    auto restartTx = std::make_unique<TEvDataShard::TEvProposeTransactionRestart>(
                        tablet,
                        txId);

                    runtime.Send(writeActor, ev->Sender, restartTx.release());

                    auto deliveryProblem = std::make_unique<TEvPipeCache::TEvDeliveryProblem>(
                        tablet,
                        false);

                    runtime.Send(writeActor, ev->Sender, deliveryProblem.release());

                    requests.emplace_back(ev.Release());

                    return TTestActorRuntime::EEventAction::DROP;
                } else if (ev->GetTypeRewrite() == TEvDataShard::TEvProposeTransactionAttach::EventType) {
                    UNIT_ASSERT(ev->Cookie == 1);

                    auto deliveryProblem = std::make_unique<TEvPipeCache::TEvDeliveryProblem>(
                        tablet,
                        true);

                    runtime.Send(writeActor, ev->Sender, deliveryProblem.release());

                    requests.emplace_back(ev.Release());

                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::EEventAction::PROCESS;
            };


            runtime.SetObserverFunc(grab);

            auto future = kikimr.RunInThreadPool([&]{
                return session.ExecuteQuery(
                    query,
                    TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            });

            const size_t requestsExpected = 2;

            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) {
                return requests.size() >= requestsExpected;
            });
            runtime.DispatchEvents(opts);
            UNIT_ASSERT(requests.size() == requestsExpected);

            auto result = runtime.WaitFuture(future);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNDETERMINED, result.GetIssues().ToString());
        }
    }

    // A GLOBAL UNIQUE index write always takes two-phase commit, so it never sits in
    // EMode::WRITE where the only retry lives. Inject one TEvDeliveryProblem with
    // NotDelivered == false after the propose was forwarded; the write must survive.
    Y_UNIT_TEST(IndexedWriteDeliveryProblem) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(false);

        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        {
            // RunCall pumps the runtime; ExtractValueSync on the test thread would not.
            auto create = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q1_(R"(
                    CREATE TABLE `/Root/IndexedWrite` (
                        key Uint64 NOT NULL,
                        uniq String NOT NULL,
                        PRIMARY KEY (key),
                        INDEX idx_uniq GLOBAL UNIQUE ON (uniq)
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        }

        {
            const TString query(Q1_(R"(
                INSERT INTO `/Root/IndexedWrite` (key, uniq) VALUES (1u, "1");
            )"));

            TActorId writeActor;
            ui64 tablet = 0;
            ui32 problemsInjected = 0;

            auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                if (tablet == 0 && ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                    auto* msg = ev->Get<NEvents::TDataEvents::TEvWriteResult>();

                    writeActor = ev->Recipient;
                    tablet = msg->Record.GetOrigin();

                    return TTestActorRuntime::EEventAction::PROCESS;
                } else if (ev->GetTypeRewrite() == TEvTxProxy::TEvProposeTransaction::EventType
                        && tablet != 0 && !problemsInjected) {
                    ++problemsInjected;
                    auto deliveryProblem = std::make_unique<TEvPipeCache::TEvDeliveryProblem>(
                        tablet,
                        /* notDelivered = */ false);

                    runtime.Send(writeActor, ev->Sender, deliveryProblem.release());
                }

                return TTestActorRuntime::EEventAction::PROCESS;
            };

            // The observer must not outlive the state it captures: the runtime keeps
            // dispatching through it while kikimr tears down.
            auto previousObserver = runtime.SetObserverFunc(grab);

            auto future = kikimr.RunInThreadPool([&]{
                return session.ExecuteQuery(query,
                    TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            });

            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) {
                return problemsInjected > 0;
            });
            runtime.DispatchEvents(opts, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(problemsInjected, 1u);

            auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
            UNIT_ASSERT_C(result.GetStatus() == EStatus::SUCCESS,
                "write did not survive the delivery problem: status=" << result.GetStatus()
                << " issues=" << result.GetIssues().ToString());

            runtime.SetObserverFunc(previousObserver);
        }
    }
}
}
}
