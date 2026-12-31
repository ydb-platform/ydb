#include "kqp_sink_common.h"

#include <deque>

#include <ydb/core/kqp/common/buffer/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/rm_service/kqp_snapshot_manager.h>
#include <ydb/core/kqp/runtime/kqp_write_actor_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/common_helper.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/base/tablet_pipecache.h>

#include <util/generic/scope.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(KqpReadCommitted) {
    class TReadSeesLastCommitted : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            size_t evWriteCounter = 0;
            size_t evReadCounter = 0;
            size_t evCreateSnapshotCounter = 0;

            auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                    ++evWriteCounter;
                } else if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvRead::EventType) {
                    ++evReadCounter;
                    auto* evRead = ev->Get<NKikimr::TEvDataShard::TEvRead>();
                    auto& snapshot = evRead->Record.GetSnapshot();
                    UNIT_ASSERT(snapshot.GetStep() != 0);
                    UNIT_ASSERT(snapshot.GetTxId() != 0);
                } else if (ev->GetTypeRewrite() == NKikimr::NKqp::TEvKqpSnapshot::TEvCreateSnapshotRequest::EventType) {
                    ++evCreateSnapshotCounter;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };

            auto saveObserver = runtime.SetObserverFunc(grab);
            Y_DEFER {
                runtime.SetObserverFunc(saveObserver);
            };

            // Session1 starts a Read Committed transaction and reads initial data
            {
                //TEST: TEvCreateSnapshotRequest, EvRead
                auto future1 = Kikimr->RunInThreadPool([&] {
                    return session1.ExecuteQuery(Q_(R"(
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return evCreateSnapshotCounter >= 1 && evReadCounter >= 1;
                    });
                    runtime.DispatchEvents(opts);
                    UNIT_ASSERT(evCreateSnapshotCounter >= 1);
                    UNIT_ASSERT(evReadCounter >= 1);
                }

                auto result = runtime.WaitFuture(future1);
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
                auto tx1 = result.GetTransaction();
                UNIT_ASSERT(tx1);

                // Session2 commits changes to the same data
                {
                    //TEST: EvWrite
                    auto future2 = Kikimr->RunInThreadPool([&] {
                        return session2.ExecuteQuery(Q_(R"(
                            UPSERT INTO `/Root/Test` (Group, Name, Comment, Amount)
                            VALUES (1U, "Paul", "Changed Other", 100u);
                        )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
                    });

                    {
                        TDispatchOptions opts2;
                        opts2.FinalEvents.emplace_back([&](IEventHandle&) {
                            return evWriteCounter >= 1;
                        });
                        runtime.DispatchEvents(opts2);
                        UNIT_ASSERT(evWriteCounter >= 1);
                    }

                    auto result2 = runtime.WaitFuture(future2);
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                }

                // Session1 reads again within the same transaction and should see the committed changes
                // This demonstrates that Read Committed sees the latest committed data
                {
                    Cerr << "TEST >> READ 2 --- " << Endl;
                    //TEST: TEvCreateSnapshotRequest, EvRead, TEvCreateSnapshotRequest, EvRead
                    size_t evCreateSnapshotBefore = evCreateSnapshotCounter;
                    size_t evReadBefore = evReadCounter;

                    auto future3 = Kikimr->RunInThreadPool([&] {
                        return session1.ExecuteQuery(Q_(R"(
                            SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;

                            SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                        )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    });

                    {
                        TDispatchOptions opts3;
                        opts3.FinalEvents.emplace_back([&](IEventHandle&) {
                            return (evCreateSnapshotCounter - evCreateSnapshotBefore) >= 1 && (evReadCounter - evReadBefore) >= 1; // TODO: 2???
                        });
                        runtime.DispatchEvents(opts3);
                        UNIT_ASSERT((evCreateSnapshotCounter - evCreateSnapshotBefore) >= 1);
                        UNIT_ASSERT((evReadCounter - evReadBefore) >= 1);
                    }

                    auto result2 = runtime.WaitFuture(future3);
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                    CompareYson(R"([[[100u];["Changed Other"];1u;"Paul"]])", FormatResultSetYson(result2.GetResultSet(0)));
                    CompareYson(R"([[[100u];["Changed Other"];1u;"Paul"]])", FormatResultSetYson(result2.GetResultSet(1)));
                }

                // Commit the transaction
                {
                    auto future4 = Kikimr->RunInThreadPool([&] {
                        return tx1->Commit().ExtractValueSync();
                    });
                    auto result2 = runtime.WaitFuture(future4);
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                }
            }

            // Verify the final state
            {
                auto future5 = Kikimr->RunInThreadPool([&] {
                    return session1.ExecuteQuery(Q_(R"(
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
                });
                auto result = runtime.WaitFuture(future5);
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[100u];["Changed Other"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(TReadSeesLastCommittedOltp) {
        TReadSeesLastCommitted tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TReadSeesOwnChanges : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            // Session1 starts a Read Committed transaction
            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    PRAGMA ydb.DefaultTxMode="ReadCommittedRW";
                    SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
                auto tx1 = result.GetTransaction();
                UNIT_ASSERT(tx1);

                // Session2 commits first change
                {
                    auto result2 = session2.ExecuteQuery(Q_(R"(
                        UPSERT INTO `/Root/Test` (Group, Name, Comment, Amount)
                        VALUES (1U, "Paul", "First Change", 100u);
                    )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                }

                // Session1 reads and sees first committed change
                {
                    auto result2 = session1.ExecuteQuery(Q_(R"(
                        PRAGMA ydb.DefaultTxMode="ReadCommittedRW";
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                    CompareYson(R"([[[100u];["First Change"];1u;"Paul"]])", FormatResultSetYson(result2.GetResultSet(0)));
                }

                // Session1 writes second change
                {
                    auto result2 = session1.ExecuteQuery(Q_(R"(
                        UPSERT INTO `/Root/Test` (Group, Name, Comment, Amount)
                        VALUES (1U, "Paul", "Second Change", 200u);
                    )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                }

                // Session1 reads and sees second committed change
                {
                    auto result2 = session1.ExecuteQuery(Q_(R"(
                        PRAGMA ydb.DefaultTxMode="ReadCommittedRW";
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                    CompareYson(R"([[[200u];["Second Change"];1u;"Paul"]])", FormatResultSetYson(result2.GetResultSet(0)));
                }

                // Commit the transaction
                {
                    auto result2 = tx1->Commit().ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                }
            }

            // Verify the final state
            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[200u];["Second Change"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(TReadSeesOwnChangesOltp) {
        TReadSeesOwnChanges tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(ReadAfterWriteDoesNotFlush) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto execute = [&](const TString& query, TTxControl txControl) {
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery(query, txControl).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        execute("CREATE TABLE Items (Key Uint32 NOT NULL, Value Uint32 NOT NULL, PRIMARY KEY (Key))", TTxControl::NoTx());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t flushCount = 0;
        auto observer = runtime.AddObserver<TEvKqpBuffer::TEvFlush>([&](auto&) { ++flushCount; });

        auto write = execute("UPSERT INTO Items (Key, Value) VALUES (1u, 42u)",
            TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
        auto tx = write.GetTransaction();
        UNIT_ASSERT(tx);
        UNIT_ASSERT(flushCount > 0);
        const auto flushesAfterWrite = flushCount;

        const TString select = "SELECT Value FROM Items WHERE Key = 1u";
        for (size_t i = 0; i < 2; ++i) {
            auto read = execute(select, TTxControl::Tx(*tx));
            CompareYson("[[42u]]", FormatResultSetYson(read.GetResultSet(0)));
            UNIT_ASSERT_VALUES_EQUAL(flushCount, flushesAfterWrite);
        }

        auto rollback = kikimr.RunCall([&] { return tx->Rollback().ExtractValueSync(); });
        UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());
        auto read = execute(select, TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
        UNIT_ASSERT_VALUES_EQUAL(read.GetResultSet(0).RowsCount(), 0u);
    }

    Y_UNIT_TEST(FlushReportsCurrentTableAndUnlinksActiveActors) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto execute = [&](const TString& query, TTxControl txControl) {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(query, txControl, TExecuteQuerySettings().StatsMode(EStatsMode::Full)).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        execute(R"(CREATE TABLE A (Key Uint32 NOT NULL, Value Uint32,
                    INDEX ByValue GLOBAL UNIQUE ON (Value), PRIMARY KEY (Key)))", TTxControl::NoTx());
        execute("CREATE TABLE B (Key Uint32 NOT NULL, PRIMARY KEY (Key))", TTxControl::NoTx());

        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto indexShards = GetTableShards(&server, runtime.AllocateEdgeActor(), "/Root/A/ByValue/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(indexShards.size(), 1);
        size_t indexLockRequests = 0;
        TActorId lockActorA, lookupActorA;
        auto forwards = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            if (ev->Get()->Ev->Type() == NEvents::TDataEvents::TEvLockRows::EventType) {
                indexLockRequests += ev->Get()->TabletId == indexShards.front();
                if (!lockActorA) {
                    lockActorA = ev->Sender;
                }
            } else if (!lookupActorA && ev->Get()->Ev->Type() == TEvDataShard::TEvRead::EventType
                    && runtime.FindActorName(ev->Sender) == "KQP_BUFFER_LOOKUP_ACTOR") {
                lookupActorA = ev->Sender;
            }
        });
        size_t lockUnlinks = 0, lookupUnlinks = 0;
        auto unlinks = runtime.AddObserver<TEvPipeCache::TEvUnlink>([&](auto& ev) {
            lockUnlinks += ev->Sender == lockActorA;
            lookupUnlinks += ev->Sender == lookupActorA;
        });
        THashMap<TString, ui64> writes;
        auto reports = runtime.AddObserver<TEvKqpBuffer::TEvResult>([&](auto& ev) {
            if (const auto& stats = ev->Get()->Stats) {
                for (const auto& table : stats->GetTables()) {
                    writes[table.GetTablePath()] += table.GetWriteRows();
                }
            }
        });

        auto first = execute("UPSERT INTO A (Key, Value) VALUES (1u, 10u)", TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
        auto tx = first.GetTransaction();
        UNIT_ASSERT(tx);
        UNIT_ASSERT(lockActorA);
        UNIT_ASSERT(lookupActorA);
        UNIT_ASSERT_VALUES_EQUAL(lockUnlinks, 1);
        UNIT_ASSERT_VALUES_EQUAL(lookupUnlinks, 1);
        UNIT_ASSERT_VALUES_EQUAL(writes.at("/Root/A"), 1);
        // The unique-index key is locked and inserted, but the lookup in the empty index reads no rows.
        UNIT_ASSERT(indexLockRequests > 0);
        UNIT_ASSERT(first.GetStats());
        ui64 indexReads = 0, indexWrites = 0;
        for (const auto& phase : first.GetStats()->GetQueryPhases()) {
            for (const auto& table : phase.GetTableAccess()) {
                if (table.GetName() == "/Root/A/ByValue/indexImplTable") {
                    indexReads += table.GetReads().GetRows();
                    indexWrites += table.GetUpdates().GetRows();
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(indexWrites, 1);
        UNIT_ASSERT_VALUES_EQUAL(indexReads, 0);
        writes.clear();

        execute("UPSERT INTO B (Key) VALUES (1u)", TTxControl::Tx(*tx));
        UNIT_ASSERT(!writes.contains("/Root/A"));
        UNIT_ASSERT_VALUES_EQUAL(writes.at("/Root/B"), 1);
        UNIT_ASSERT_VALUES_EQUAL(lockUnlinks, 1);
        UNIT_ASSERT_VALUES_EQUAL(lookupUnlinks, 1);
        writes.clear();

        execute("UPSERT INTO A (Key, Value) VALUES (2u, 20u)", TTxControl::Tx(*tx));
        UNIT_ASSERT_VALUES_EQUAL(writes.at("/Root/A"), 1);
        UNIT_ASSERT(!writes.contains("/Root/B"));
        UNIT_ASSERT_VALUES_EQUAL(lockUnlinks, 2);
        UNIT_ASSERT_VALUES_EQUAL(lookupUnlinks, 2);
        auto commit = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(FlushWaitsForMainTableAndIndexAcks, MainTableFirst) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableReadCommittedIsolation(true);
        config->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                CREATE TABLE Items (Key Uint32 NOT NULL, Value Uint32,
                    INDEX ByValue GLOBAL ON (Value), PRIMARY KEY (Key))
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const auto mainShards = GetTableShards(&server, sender, "/Root/Items");
        const auto indexShards = GetTableShards(&server, sender, "/Root/Items/ByValue/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(mainShards.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(indexShards.size(), 1);
        const auto mainShard = mainShards.front();
        const auto indexShard = indexShards.front();
        UNIT_ASSERT_UNEQUAL(mainShard, indexShard);

        TActorId buffer;
        size_t reports = 0;
        auto flushes = runtime.AddObserver<TEvKqpBuffer::TEvFlush>([&](auto& ev) {
            buffer = ev->GetRecipientRewrite();
        });
        auto results = runtime.AddObserver<TEvKqpBuffer::TEvResult>([&](auto& ev) {
            reports += ev->Sender == buffer;
        });
        using TWrite = NEvents::TDataEvents::TEvWrite;
        using TWriteResult = NEvents::TDataEvents::TEvWriteResult;
        THashMap<ui64, std::pair<TActorId, ui64>> outstanding;
        auto writes = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto& forward = *ev->Get();
            if (forward.Ev->Type() == TWrite::EventType
                    && (forward.TabletId == mainShard || forward.TabletId == indexShard)) {
                outstanding[forward.TabletId] = {ev->Sender, ev->Cookie};
            }
        });
        auto isWriteAck = [&](const TWriteResult::TPtr& ev) {
            const auto* write = outstanding.FindPtr(ev->Get()->Record.GetOrigin());
            return write && ev->GetRecipientRewrite() == write->first && ev->Cookie == write->second
                && ev->Get()->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED;
        };
        TBlockEvents<TWriteResult> acks(runtime, isWriteAck);
        auto write = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key, Value) VALUES (1u, 42u)",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
        });
        runtime.WaitFor("main table and index write acknowledgements", [&] { return acks.size() == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT(buffer);
        UNIT_ASSERT_UNEQUAL(acks[0]->Get()->Record.GetOrigin(), acks[1]->Get()->Record.GetOrigin());
        const auto firstShard = MainTableFirst ? mainShard : indexShard;
        if (acks.front()->Get()->Record.GetOrigin() != firstShard) {
            std::swap(acks[0], acks[1]);
        }
        // Verify that the first ACK reached its writer before checking the flush result.
        bool firstAckDelivered = false;
        auto delivered = runtime.AddObserver<TWriteResult>([&](auto& ev) {
            firstAckDelivered |= isWriteAck(ev) && ev->Get()->Record.GetOrigin() == firstShard;
        });
        acks.Unblock(1);
        runtime.WaitFor("first write acknowledgement delivered", [&] { return firstAckDelivered; }, TDuration::Seconds(30));
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(reports, 0);
        acks.Stop().Unblock();
        auto result = runtime.WaitFuture(write);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(reports, 1);
        auto tx = result.GetTransaction();
        UNIT_ASSERT(tx);
        auto commit = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
    }

    void CheckOverloadWithoutSubscriptionDuringFlush(bool writeSeqNum, bool exhaustRetries) {
        const auto previousWriteSettings = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
        Y_DEFER { SetWriteActorSettings(previousWriteSettings); };
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        settings.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(writeSeqNum);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery("CREATE TABLE Items (Key Uint32 NOT NULL, PRIMARY KEY (Key))",
                TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        if (exhaustRetries) {
            // Exercise a same-shard resolve and exhaust the budget on the very next write.
            auto limits = MakeIntrusive<TWriteActorSettings>(GetWriteActorSettings());
            limits->MaxWriteAttempts = 1;
            limits->MaxRetryResolvesPerShard = 1;
            SetWriteActorSettings(limits);
        }
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        using TEvWrite = NEvents::TDataEvents::TEvWrite;
        // The waits also depend on the SDK thread delivering the request or completing its future.
        runtime.SetFastSimulatedTime(false);
        TBlockEvents<TEvPipeCache::TEvForward> writes(runtime, [](const auto& ev) {
            const auto* write = dynamic_cast<const TEvWrite*>(ev->Get()->Ev.Get());
            return write && write->Record.OperationsSize() > 0;
        });
        const auto reject = [&](const TEvPipeCache::TEvForward::TPtr& write, const TString& issue) {
            const auto& record = static_cast<const TEvWrite&>(*write->Get()->Ev).Record;
            auto rejection = NEvents::TDataEvents::TEvWriteResult::BuildError(write->Get()->TabletId, record.GetTxId(),
                NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED, issue);
            runtime.Send(new IEventHandle(write->Sender, write->GetRecipientRewrite(), rejection.release(), 0, write->Cookie));
        };
        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key) VALUES (7u)",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
        });
        runtime.WaitFor("first uncommitted write", [&] { return !writes.empty() || future.IsReady(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(writes.size(), 1u);
        auto first = std::move(writes.front());
        writes.pop_front();
        const auto& record = static_cast<const TEvWrite&>(*first->Get()->Ev).Record;
        UNIT_ASSERT_VALUES_EQUAL(record.OperationsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetOperations(0).HasWriteSeqNum(), writeSeqNum);
        const TString firstIssue = "MaxTxInFly was exceeded";
        const TString retryIssue = "MaxTxInFly was exceeded on retry";
        reject(first, firstIssue);

        runtime.WaitFor("retry or flush error", [&] { return !writes.empty() || future.IsReady(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(writes.size(), writeSeqNum ? 1u : 0u);
        if (writeSeqNum) {
            const auto& retry = writes.front();
            UNIT_ASSERT_VALUES_EQUAL(retry->Get()->TabletId, first->Get()->TabletId);
            const auto& retried = static_cast<const TEvWrite&>(*retry->Get()->Ev).Record;
            UNIT_ASSERT_VALUES_EQUAL(retried.OperationsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(retried.GetOperations(0).GetWriteSeqNum().SerializeAsString(),
                record.GetOperations(0).GetWriteSeqNum().SerializeAsString());
            if (exhaustRetries) {
                reject(retry, retryIssue);
                writes.pop_front();
                runtime.WaitFor("overload after retry budget exhaustion", [&] {
                    return !writes.empty() || future.IsReady();
                }, TDuration::Seconds(30));
                UNIT_ASSERT(writes.empty());
            }
        }
        writes.Stop().Unblock();
        auto result = runtime.WaitFuture(future);
        if (!writeSeqNum || exhaustRetries) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), exhaustRetries ? retryIssue : firstIssue);
            return;
        }
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto tx = result.GetTransaction();
        UNIT_ASSERT(tx);
        auto commit = kikimr.RunCall([&] { return tx->Commit().ExtractValueSync(); });
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        auto read = kikimr.RunCall([&] {
            return session.ExecuteQuery("SELECT Key FROM Items", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson("[[7u]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(OverloadWithoutSubscriptionDuringFlush, WriteSeqNum) {
        CheckOverloadWithoutSubscriptionDuringFlush(WriteSeqNum, /*exhaustRetries=*/false);
    }

    Y_UNIT_TEST(OverloadWithoutSubscriptionExhaustsRetryBudgetDuringFlush) {
        CheckOverloadWithoutSubscriptionDuringFlush(/*writeSeqNum=*/true, /*exhaustRetries=*/true);
    }

    Y_UNIT_TEST(CancelReadAfterWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto create = kikimr.RunCall([&] {
            return session.ExecuteQuery("CREATE TABLE Items (Key Uint32 NOT NULL, PRIMARY KEY (Key))",
                TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        auto write = kikimr.RunCall([&] {
            return session.ExecuteQuery("UPSERT INTO Items (Key) VALUES (1u)",
                TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        auto tx = write.GetTransaction();
        UNIT_ASSERT(tx);

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        TActorId executer;
        auto observer = runtime.AddObserver<TEvKqpExecuter::TEvTxRequest>([&](auto& ev) {
            executer = ev->GetRecipientRewrite();
        });
        // Hold the shard reply so cancellation reaches the executer while the read is in flight.
        TBlockEvents<TEvDataShard::TEvReadResult> replies(runtime);
        auto read = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery("SELECT Key FROM Items WHERE Key = 1u",
                TTxControl::Tx(*tx)).ExtractValueSync();
        });
        runtime.WaitFor("shard read reply", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(executer);
        runtime.Send(new IEventHandle(executer, runtime.AllocateEdgeActor(),
            new TEvKqp::TEvAbortExecution(NYql::NDqProto::StatusIds::CANCELLED, "Cancel read")));
        replies.Stop().Unblock();
        auto result = runtime.WaitFuture(read);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::CANCELLED, result.GetIssues().ToString());
    }

    class TReadDoesNotSeeUncommitted : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            // Session1 starts a Read Committed transaction
            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    PRAGMA ydb.DefaultTxMode="ReadCommittedRW";
                    SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
                auto tx1 = result.GetTransaction();
                UNIT_ASSERT(tx1);

                // Session2 starts a transaction but does not commit
                auto result2 = session2.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/Test` (Group, Name, Comment, Amount)
                    VALUES (1U, "Paul", "Uncommitted Change", 100u);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                auto tx2 = result2.GetTransaction();
                UNIT_ASSERT(tx2);

                // Session1 reads and should NOT see the uncommitted change
                {
                    auto result3 = session1.ExecuteQuery(Q_(R"(
                        PRAGMA ydb.DefaultTxMode="ReadCommittedRW";
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result3.GetStatus(), EStatus::SUCCESS, result3.GetIssues().ToString());
                    CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result3.GetResultSet(0)));
                }

                // Session2 commits
                {
                    auto result3 = tx2->Commit().ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result3.GetStatus(), EStatus::SUCCESS, result3.GetIssues().ToString());
                }

                // Session1 reads again and now sees the committed change
                {
                    auto result3 = session1.ExecuteQuery(Q_(R"(
                        PRAGMA ydb.DefaultTxMode="ReadCommittedRW";
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result3.GetStatus(), EStatus::SUCCESS, result3.GetIssues().ToString());
                    CompareYson(R"([[[100u];["Uncommitted Change"];1u;"Paul"]])", FormatResultSetYson(result3.GetResultSet(0)));
                }

                // Commit the transaction
                {
                    auto result3 = tx1->Commit().ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result3.GetStatus(), EStatus::SUCCESS, result3.GetIssues().ToString());
                }
            }

            // Verify the final state
            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[100u];["Uncommitted Change"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(TReadDoesNotSeeUncommittedOltp) {
        TReadDoesNotSeeUncommitted tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    // Verifies that Read Committed uses a fresh snapshot for each operation
    // (ExecuteQuery) inside a long-running transaction and does not cache the
    // snapshot from the first operation in the shared buffer lock actor.
    // All TEvLockRows requests of one operation must carry that operation's own
    // snapshot, and consecutive operations must observe different snapshots.
    class TReadCommittedFreshSnapshotPerOperation : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            std::vector<std::pair<ui64, ui64>> lockSnapshots;

            auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
                if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType) {
                    auto* lockEv = ev->Get<NKikimr::NEvents::TDataEvents::TEvLockRows>();
                    const auto& snapshot = lockEv->Record.GetSnapshot();
                    lockSnapshots.emplace_back(snapshot.GetStep(), snapshot.GetTxId());
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };

            auto saveObserver = runtime.SetObserverFunc(grab);
            Y_DEFER {
                runtime.SetObserverFunc(saveObserver);
            };

            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            // Begin a Read Committed transaction
            {
                auto future0 = Kikimr->RunInThreadPool([&] {
                    return session1.ExecuteQuery(Q_(R"(
                        SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                    )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                });
                auto result0 = runtime.WaitFuture(future0);
                UNIT_ASSERT_VALUES_EQUAL_C(result0.GetStatus(), EStatus::SUCCESS, result0.GetIssues().ToString());
                auto tx1 = result0.GetTransaction();
                UNIT_ASSERT(tx1);

                // First write operation: the buffer lock actor caches its snapshot.
                {
                    auto future1 = Kikimr->RunInThreadPool([&] {
                        return session1.ExecuteQuery(Q_(R"(
                            UPDATE `/Root/Test` SET Amount = 100u WHERE Name == "Paul";
                        )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    });
                    auto result1 = runtime.WaitFuture(future1);
                    UNIT_ASSERT_VALUES_EQUAL_C(result1.GetStatus(), EStatus::SUCCESS, result1.GetIssues().ToString());
                }

                UNIT_ASSERT(lockSnapshots.size() >= 1);
                const auto firstSnapshot = lockSnapshots.front();

                // Read Committed operations execute as immediate (uncoordinated) writes, so they
                // don't advance the coordinator's read-step (TEvAcquireReadStep returns
                // Max(LastSentStep, LastAcquired) without incrementing). To make the next
                // operation observe a different (fresh) snapshot value, an independent
                // coordinator-planned (serializable, read+write) transaction must move the
                // time first; otherwise a correct implementation and the buggy one emit
                // identical lock snapshots and the test cannot tell them apart.
                // Use a separate table so session1's row locks cannot abort this commit.
                // Serializable writes don't emit TEvLockRows, so only session1's
                // operations contribute to lockSnapshots.
                {
                    auto futureCommit = Kikimr->RunInThreadPool([&] {
                        return session2.ExecuteQuery(Q_(R"(
                            UPDATE `/Root/Test2` SET Amount = 7300ul WHERE Name == "Tony";
                        )"), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                    });
                    auto resultCommit = runtime.WaitFuture(futureCommit);
                    UNIT_ASSERT_VALUES_EQUAL_C(resultCommit.GetStatus(), EStatus::SUCCESS, resultCommit.GetIssues().ToString());
                }

                // Second write operation in the same transaction must acquire and use
                // a fresh snapshot, and must not reuse the first operation's cached one.
                {
                    auto future2 = Kikimr->RunInThreadPool([&] {
                        return session1.ExecuteQuery(Q_(R"(
                            UPDATE `/Root/Test` SET Amount = 200u WHERE Name == "Paul";
                        )"), TTxControl::Tx(*tx1)).ExtractValueSync();
                    });
                    auto result2 = runtime.WaitFuture(future2);
                    UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                }

                UNIT_ASSERT(lockSnapshots.size() >= 2);

                bool sawFreshSnapshot = false;
                for (const auto& snapshot : lockSnapshots) {
                    if (snapshot != firstSnapshot) {
                        sawFreshSnapshot = true;
                        break;
                    }
                }
                UNIT_ASSERT_C(sawFreshSnapshot,
                    "Read Committed must use a per-operation snapshot, but all TEvLockRows "
                    "requests carried the same (cached) snapshot from the first operation");

                {
                    auto future3 = Kikimr->RunInThreadPool([&] {
                        return tx1->Commit().ExtractValueSync();
                    });
                    auto result3 = runtime.WaitFuture(future3);
                    UNIT_ASSERT_VALUES_EQUAL_C(result3.GetStatus(), EStatus::SUCCESS, result3.GetIssues().ToString());
                }
            }
        }
    };

    Y_UNIT_TEST(TReadCommittedFreshSnapshotPerOperationOltp) {
        TReadCommittedFreshSnapshotPerOperation tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TReadCommittedTakesLocks : public TTableDataModificationTester {
    public:
        TReadCommittedTakesLocks(TString effectQuery, size_t evReadsExpected, size_t evWritesExpected, size_t evLocksExpected)
            : EffectQuery(effectQuery)
            , EvReadsExpected(evReadsExpected)
            , EvWritesExpected(evWritesExpected)
            , EvLocksExpected(evLocksExpected) {
        }
    protected:
        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            size_t evLockCounter = 0;
            size_t evLockResultCounter = 0;
            size_t evReadCounter = 0;
            size_t evWriteCounter = 0;

            auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
                if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType) {
                    ++evLockCounter;
                    auto* lockEv = ev->Get<NKikimr::NEvents::TDataEvents::TEvLockRows>();
                    auto lockMode = lockEv->Record.GetLockMode();
                    UNIT_ASSERT_VALUES_EQUAL(lockMode, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE);
                } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRowsResult::EventType) {
                    ++evLockResultCounter;
                } else if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvRead::EventType) {
                    ++evReadCounter;
                    auto* readEv = ev->Get<NKikimr::TEvDataShard::TEvRead>();
                    auto lockMode = readEv->Record.GetLockMode();
                    UNIT_ASSERT_VALUES_EQUAL(lockMode, NKikimrDataEvents::PESSIMISTIC_NONE);
                } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                    ++evWriteCounter;
                    auto* writeEv = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                    auto lockMode = writeEv->Record.GetLockMode();
                    UNIT_ASSERT_VALUES_EQUAL(lockMode, NKikimrDataEvents::PESSIMISTIC_NONE);
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };

            auto saveObserver = runtime.SetObserverFunc(grab);
            Y_DEFER { runtime.SetObserverFunc(saveObserver); };

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(EffectQuery, TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
            });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return evReadCounter >= 1 && evWriteCounter >= 1;
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
            }

            auto result = runtime.WaitFuture(future);

            Cerr << "Result status: " << result.GetStatus() << Endl;
            Cerr << "evReadCounter: " << evReadCounter << ", evLockCounter: " << evLockCounter 
                 << ", evLockResultCounter: " << evLockResultCounter << ", evWriteCounter: " << evWriteCounter << Endl;
            if (result.GetStatus() != EStatus::SUCCESS) {
                Cerr << "Issues: " << result.GetIssues().ToString() << Endl;
            }

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(evReadCounter == EvReadsExpected);
            UNIT_ASSERT(evLockCounter == EvLocksExpected);
            UNIT_ASSERT(evLockResultCounter == EvLocksExpected);
            UNIT_ASSERT(evWriteCounter == EvWritesExpected);
        }
    
        const TString EffectQuery;
        const size_t EvReadsExpected;
        const size_t EvWritesExpected;
        const size_t EvLocksExpected;
    };

    Y_UNIT_TEST(TUpdateWhereTakesLocks) {
        TReadCommittedTakesLocks tester(R"(UPDATE `/Root/Test` SET Comment = "Updated" WHERE Name == "Paul")", 1, 2, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TDeleteWhereTakesLocks) {
        TReadCommittedTakesLocks tester(R"(DELETE FROM `/Root/Test` WHERE Name == "Paul")", 1, 2, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TUpdateOnTakesLocks) {
        TReadCommittedTakesLocks tester(R"(UPDATE `/Root/Test` ON (Group, Name, Comment) VALUES (1u, "Paul", "Updated"))", 0, 2, 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TDeleteOnTakesLocks) {
        TReadCommittedTakesLocks tester(R"(DELETE FROM `/Root/Test` ON (Group, Name) VALUES (1u, "Paul"))", 0, 2, 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TUpsertTakesLocks) {
        TReadCommittedTakesLocks tester(R"(UPSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (1u, "Paul", "Upserted"))", 0, 2, 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TReplaceTakesLocks) {
        TReadCommittedTakesLocks tester(R"(REPLACE INTO `/Root/Test` (Group, Name, Comment) VALUES (1u, "Paul", "Replaced"))", 0, 2, 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TInsertTakesLocks) {
        TReadCommittedTakesLocks tester(R"(INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (1u, "Unknown", "Inserted"))", 0, 2, 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TUpdateWhereTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(UPDATE `/Root/Test2` SET Comment = "Updated" WHERE Name == "Paul")", 3, 4, 3);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TDeleteWhereTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(DELETE FROM `/Root/Test2` WHERE Name == "Paul")", 1, 4, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TUpdateOnTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(UPDATE `/Root/Test2` ON (Group, Name, Comment) VALUES (1u, "Paul", "Updated"))", 2, 4, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TDeleteOnTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(DELETE FROM `/Root/Test2` ON (Group, Name) VALUES (1u, "Paul"))", 1, 4, 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TUpsertTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(UPSERT INTO `/Root/Test2` (Group, Name, Comment) VALUES (1u, "Paul", "Upserted"))", 2, 4, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TReplaceTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(REPLACE INTO `/Root/Test2` (Group, Name, Comment) VALUES (1u, "Paul", "Replaced"))", 2, 4, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TInsertTakesLocksWithUniqueIndex) {
        TReadCommittedTakesLocks tester(R"(INSERT INTO `/Root/Test2` (Group, Name, Comment) VALUES (1u, "Unknown", "Inserted"))", 1, 4, 2);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TMultiStatementsDifferentTables) {
        TReadCommittedTakesLocks tester(R"(
            INSERT INTO `/Root/Test2` (Group, Name, Comment) VALUES (1u, "Unknown", "Inserted");
            INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (1u, "Unknown", "Inserted");
            )", 1 + 0, 4 + 2, 2 + 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TMultiStatementsUpdateInsert) {
        TReadCommittedTakesLocks tester(R"(
            UPDATE `/Root/Test` SET Comment = "Updated" WHERE Name == "Paul";
            INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (2u, "New", "Inserted");
            )", 1 + 0, 1 + 1 + 1, 2 + 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TMultiStatementsSameTable) {
        TReadCommittedTakesLocks tester(R"(
            INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (1u, "First", "Inserted");
            INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (2u, "Second", "Inserted");
            )", 0 + 0, 1 + 1 + 1, 1 + 1);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TMultiStatementsInsertAndSelect) {
        TReadCommittedTakesLocks tester(R"(
            INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (5u, "ToSelect", "BeforeSelect");
            SELECT * FROM `/Root/Test` WHERE Group == 5u ORDER BY Name;
            )", 0 + 1, 1 + 1, 1 + 0);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TInsertNoLocksWithDisablePessimisticLocks) {
        TReadCommittedTakesLocks tester(R"(
            PRAGMA kikimr.KqpDisablePessimisticLocks="true";
            INSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (1u, "Unknown", "Inserted"))", 0, 2, 0);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TUpdateWhereNoLocksWithDisablePessimisticLocks) {
        TReadCommittedTakesLocks tester(R"(
            PRAGMA kikimr.KqpDisablePessimisticLocks="true";
            UPDATE `/Root/Test` SET Comment = "Updated" WHERE Name == "Paul")", 1, 2, 0);
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // Reproduces the "FDW shape": two separate ExecuteQuery calls inside one
    // ReadCommittedRW transaction. The first call INSERTs a row with
    // PRAGMA kikimr.KqpDisablePessimisticLocks="true" (pessimistic locks
    // disabled), the second call modifies the same key without the pragma.
    // A single YQL script combining both statements returns the correct result,
    // but the separate-call shape loses the uncommitted INSERT row: the second
    // operation's fresh snapshot read does not see it.
    class TReadCommittedSeparateExecuteQueries : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto execute = [&](const TString& query, TTxControl txControl) {
                return Kikimr->RunCall([&] {
                    return session.ExecuteQuery(query, std::move(txControl)).ExtractValueSync();
                });
            };

            {
                auto result = execute(Q_(R"(
                    CREATE TABLE `/Root/ReproKqpLocks` (
                        Id Uint64 NOT NULL,
                        Val Uint64 NOT NULL,
                        PRIMARY KEY (Id)
                    );
                )"), TTxControl::NoTx());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }

        void CheckId1Val(const TExecuteQueryResult& result, ui64 expectedVal) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "expected a single row (Id == 1)");
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Id").GetUint64(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Val").GetUint64(), expectedVal);
            UNIT_ASSERT_C(!parser.TryNextRow(), "expected exactly one row (Id == 1)");
        }

        void CheckId1Absent(const TExecuteQueryResult& result) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 0u);
        }
    };

    class TReadCommittedInsertThenUpdateSeparateExecuteQueries : public TReadCommittedSeparateExecuteQueries {
    protected:
        void DoExecute() override {
            TReadCommittedSeparateExecuteQueries::DoExecute();

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto execute = [&](const TString& query, TTxControl txControl) {
                return Kikimr->RunCall([&] {
                    return session.ExecuteQuery(query, std::move(txControl)).ExtractValueSync();
                });
            };

            {
                // Sanity check: a single script with INSERT+UPDATE returns Val == 11
                // and does NOT reproduce the bug.
                auto script = execute(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    INSERT INTO `/Root/ReproKqpLocks` (Id, Val) VALUES (1, 10);
                    UPDATE `/Root/ReproKqpLocks` SET Val = Val + 1 WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                UNIT_ASSERT_VALUES_EQUAL_C(script.GetStatus(), EStatus::SUCCESS, script.GetIssues().ToString());

                auto verify = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                CheckId1Val(verify, 11u);
            }

            {
                auto cleanup = execute(Q_(R"(
                    DELETE FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                UNIT_ASSERT_VALUES_EQUAL_C(cleanup.GetStatus(), EStatus::SUCCESS, cleanup.GetIssues().ToString());
            }

            {
                // The failing shape: two separate ExecuteQuery calls in one transaction.
                // The second call's read must see the row INSERTed by the first call.
                auto insert = execute(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    INSERT INTO `/Root/ReproKqpLocks` (Id, Val) VALUES (1, 10);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
                UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());
                auto tx1 = insert.GetTransaction();
                UNIT_ASSERT(tx1);

                auto update = execute(Q_(R"(
                    UPDATE `/Root/ReproKqpLocks` SET Val = Val + 1 WHERE Id == 1;
                )"), TTxControl::Tx(*tx1));
                UNIT_ASSERT_VALUES_EQUAL_C(update.GetStatus(), EStatus::SUCCESS, update.GetIssues().ToString());

                auto select = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1).CommitTx());
                CheckId1Val(select, 11u);
            }

            {
                // Committed state must match the transaction result.
                auto verify = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                CheckId1Val(verify, 11u);
            }
        }
    };

    Y_UNIT_TEST(TReadCommittedInsertThenUpdateSeparateExecuteQueriesOltp) {
        TReadCommittedInsertThenUpdateSeparateExecuteQueries tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TReadCommittedInsertThenDeleteSeparateExecuteQueries : public TReadCommittedSeparateExecuteQueries {
    protected:
        void DoExecute() override {
            TReadCommittedSeparateExecuteQueries::DoExecute();

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto execute = [&](const TString& query, TTxControl txControl) {
                return Kikimr->RunCall([&] {
                    return session.ExecuteQuery(query, std::move(txControl)).ExtractValueSync();
                });
            };

            {
                // The failing shape: two separate ExecuteQuery calls in one transaction.
                // The second call's delete must see the row INSERTed by the first call.
                auto insert = execute(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    INSERT INTO `/Root/ReproKqpLocks` (Id, Val) VALUES (1, 10);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
                UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());
                auto tx1 = insert.GetTransaction();
                UNIT_ASSERT(tx1);

                auto del = execute(Q_(R"(
                    DELETE FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1));
                UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());

                auto select = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1).CommitTx());
                CheckId1Absent(select);
            }

            {
                // Committed state must match the transaction result.
                auto verify = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                CheckId1Absent(verify);
            }
        }
    };

    Y_UNIT_TEST(TReadCommittedInsertThenDeleteSeparateExecuteQueriesOltp) {
        TReadCommittedInsertThenDeleteSeparateExecuteQueries tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // Same shape as TReadCommittedInsertThenDeleteSeparateExecuteQueries, but on a
    // table with a GLOBAL UNIQUE index: the second call's delete must also see the
    // uncommitted index entry written by the first call.
    class TReadCommittedInsertThenDeleteWithUniqueIndexSeparateExecuteQueries : public TReadCommittedSeparateExecuteQueries {
    protected:
        void DoExecute() override {
            TReadCommittedSeparateExecuteQueries::DoExecute();

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto execute = [&](const TString& query, TTxControl txControl) {
                return Kikimr->RunCall([&] {
                    return session.ExecuteQuery(query, std::move(txControl)).ExtractValueSync();
                });
            };

            {
                auto create = execute(Q_(R"(
                    CREATE TABLE `/Root/ReproKqpLocksIdx` (
                        Id Uint64 NOT NULL,
                        Val Uint64 NOT NULL,
                        PRIMARY KEY (Id),
                        INDEX idx_val GLOBAL UNIQUE ON (Val)
                    );
                )"), TTxControl::NoTx());
                UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
            }

            {
                auto insert = execute(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    INSERT INTO `/Root/ReproKqpLocksIdx` (Id, Val) VALUES (1, 10);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
                UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());
                auto tx1 = insert.GetTransaction();
                UNIT_ASSERT(tx1);

                auto del = execute(Q_(R"(
                    DELETE FROM `/Root/ReproKqpLocksIdx` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1));
                UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());

                auto select = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocksIdx` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1).CommitTx());
                CheckId1Absent(select);
            }

            {
                // Committed state must match the transaction result.
                auto verify = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocksIdx` WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                CheckId1Absent(verify);
            }
        }
    };

    Y_UNIT_TEST(TReadCommittedInsertThenDeleteWithUniqueIndexSeparateExecuteQueriesOltp) {
        TReadCommittedInsertThenDeleteWithUniqueIndexSeparateExecuteQueries tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    // The first call upserts over an existing committed row with pessimistic locks
    // disabled, the second call deletes the same key. The second call's read must
    // see the uncommitted upsert of the same transaction.
    class TReadCommittedUpsertExistingThenDeleteSeparateExecuteQueries : public TReadCommittedSeparateExecuteQueries {
    protected:
        void DoExecute() override {
            TReadCommittedSeparateExecuteQueries::DoExecute();

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto execute = [&](const TString& query, TTxControl txControl) {
                return Kikimr->RunCall([&] {
                    return session.ExecuteQuery(query, std::move(txControl)).ExtractValueSync();
                });
            };

            {
                auto init = execute(Q_(R"(
                    INSERT INTO `/Root/ReproKqpLocks` (Id, Val) VALUES (1, 10);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                UNIT_ASSERT_VALUES_EQUAL_C(init.GetStatus(), EStatus::SUCCESS, init.GetIssues().ToString());
            }

            {
                auto upsert = execute(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    UPSERT INTO `/Root/ReproKqpLocks` (Id, Val) VALUES (1, 20);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
                UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
                auto tx1 = upsert.GetTransaction();
                UNIT_ASSERT(tx1);

                auto del = execute(Q_(R"(
                    DELETE FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1));
                UNIT_ASSERT_VALUES_EQUAL_C(del.GetStatus(), EStatus::SUCCESS, del.GetIssues().ToString());

                auto select = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::Tx(*tx1).CommitTx());
                CheckId1Absent(select);
            }

            {
                // Committed state must match the transaction result.
                auto verify = execute(Q_(R"(
                    SELECT Id, Val FROM `/Root/ReproKqpLocks` WHERE Id == 1;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                CheckId1Absent(verify);
            }
        }
    };

    Y_UNIT_TEST(TReadCommittedUpsertExistingThenDeleteSeparateExecuteQueriesOltp) {
        TReadCommittedUpsertExistingThenDeleteSeparateExecuteQueries tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TUpsertWithDisablePessimisticLocksVisibility : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();

            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto execute = [&](auto& session, const TString& query, TTxControl txControl) {
                return Kikimr->RunCall([&] {
                    return session.ExecuteQuery(query, std::move(txControl)).ExtractValueSync();
                });
            };

            auto result = execute(session1, Q_(R"(
                PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                UPSERT INTO `/Root/Test` (Group, Name, Comment) VALUES (7u, "Anna", "Upserted");
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            {
                // The same transaction sees its own uncommitted writes.
                result = execute(session1, Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Group == 7u ORDER BY Name;
                )"), TTxControl::Tx(*tx1));
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[#;["Upserted"];7u;"Anna"]])", FormatResultSetYson(result.GetResultSet(0)));
            }

            {
                // Other transactions do not see uncommitted writes.
                result = execute(session2, Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Group == 7u ORDER BY Name;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([])", FormatResultSetYson(result.GetResultSet(0)));
            }

            {
                // Commit the upsert transaction.
                result = execute(session1, Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Group == 7u ORDER BY Name;
                )"), TTxControl::Tx(*tx1).CommitTx());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[#;["Upserted"];7u;"Anna"]])", FormatResultSetYson(result.GetResultSet(0)));
            }

            {
                // Other transactions see the writes after commit.
                result = execute(session2, Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Group == 7u ORDER BY Name;
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[#;["Upserted"];7u;"Anna"]])", FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(TUpsertWithDisablePessimisticLocksVisibility) {
        TUpsertWithDisablePessimisticLocksVisibility tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TDisablePessimisticLocksNotReadCommitted) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/LockPragmaTest` (
                        Key Uint32 NOT NULL,
                        Value String,
                        PRIMARY KEY (Key)
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="true";
                    INSERT INTO `/Root/LockPragmaTest` (Key, Value) VALUES (1u, "test");
                )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.GetStatus() != EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(result.GetIssues().ToString().find("KqpDisablePessimisticLocks") != TString::npos,
                result.GetIssues().ToString());
        }

        {
            // Any value of the pragma is rejected for non-ReadCommitted isolation.
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    PRAGMA kikimr.KqpDisablePessimisticLocks="false";
                    INSERT INTO `/Root/LockPragmaTest` (Key, Value) VALUES (2u, "test");
                )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.GetStatus() != EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_C(result.GetIssues().ToString().find("KqpDisablePessimisticLocks") != TString::npos,
                result.GetIssues().ToString());
        }

        {
            // Pragma is not allowed to affect other queries: without the pragma line locks are taken as usual.
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    INSERT INTO `/Root/LockPragmaTest` (Key, Value) VALUES (3u, "test");
                )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    // Verifies that a read-only SELECT via a secondary index under ReadCommittedRW
    // issues TEvRead requests carrying a non-zero LockTxId and LockMode == PESSIMISTIC_NONE,
    class TReadCommittedSelectTakesLocks : public TTableDataModificationTester {
    public:
        TReadCommittedSelectTakesLocks(TString selectQuery)
            : SelectQuery(std::move(selectQuery)) {
        }
    protected:
        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            auto client = Kikimr->GetQueryClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            size_t evReadCounter = 0;
            size_t evLockCounter = 0;
            size_t evLockResultCounter = 0;
            size_t evWriteCounter = 0;

            auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
                if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType) {
                    ++evLockCounter;
                } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRowsResult::EventType) {
                    ++evLockResultCounter;
                } else if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvRead::EventType) {
                    ++evReadCounter;
                    auto* readEv = ev->Get<NKikimr::TEvDataShard::TEvRead>();
                    UNIT_ASSERT(readEv->Record.GetLockMode() == NKikimrDataEvents::PESSIMISTIC_NONE);
                    UNIT_ASSERT(readEv->Record.GetLockTxId() != 0);
                } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                    ++evWriteCounter;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };

            auto saveObserver = runtime.SetObserverFunc(grab);
            Y_DEFER { runtime.SetObserverFunc(saveObserver); };

            auto future = Kikimr->RunInThreadPool([&] {
                return session.ExecuteQuery(SelectQuery, TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
            });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return evReadCounter >= 2; // index table + main table
                });
                runtime.DispatchEvents(opts, TDuration::Seconds(30));
            }

            auto result = runtime.WaitFuture(future);

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(evLockCounter, 0);
            UNIT_ASSERT_VALUES_EQUAL(evLockResultCounter, 0);
            UNIT_ASSERT_VALUES_EQUAL(evWriteCounter, 0);
        }

        const TString SelectQuery;
    };

    Y_UNIT_TEST(TSelectBySecondaryIndexTakesLocks) {
        // /Root/Test2 (from kqp_sink_common.h) has INDEX idx_comment GLOBAL UNIQUE ON (Comment).
        // SELECT via VIEW idx_comment forces the secondary-index scan -> stream-lookup plan.
        TReadCommittedSelectTakesLocks tester(
            R"(SELECT Group, Name, Amount, Comment FROM `/Root/Test2` VIEW idx_comment WHERE Comment IN ("1", "2"))");
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TpccPaymentReturningConflict : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        }

        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            auto client = Kikimr->GetQueryClient();
            auto tableClient = Kikimr->GetTableClient();
            auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            {
                const TString createQuery = Sprintf(R"(
                    CREATE TABLE `/Root/warehouse` (
                        W_ID       Int32          NOT NULL,
                        W_YTD      Double,
                        W_TAX      Double,
                        W_NAME     Utf8,
                        W_STREET_1 Utf8,
                        W_STREET_2 Utf8,
                        W_CITY     Utf8,
                        W_STATE    Utf8,
                        W_ZIP      Utf8,

                        PRIMARY KEY (W_ID)
                    );
                )");
                auto result = Kikimr->RunCall([&] {
                    return tableClient.GetSession().GetValueSync().GetSession().ExecuteSchemeQuery(createQuery).GetValueSync();
                });
                UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            }

            {
                auto session = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
                Kikimr->RunCall([&] {
                    auto it = session.ExecuteQuery(
                        R"(
                            INSERT INTO `/Root/warehouse` (W_ID, W_YTD, W_TAX, W_NAME, W_STREET_1, W_STREET_2, W_CITY, W_STATE, W_ZIP) VALUES
                                (1, 1.1, 1.2, "name", "street1", "street2", "city", "state", "zip");
                        )",
                        NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
                    UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                });
            }

            size_t evLockCounter = 0;
            size_t evLockResultCounter = 0;
            size_t evReadCounter = 0;
            size_t evWriteCounter = 0;

            std::vector<std::unique_ptr<IEventHandle>> blockedLocks;

            auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
                if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType) {
                    ++evLockCounter;
                    auto* lockEv = ev->Get<NKikimr::NEvents::TDataEvents::TEvLockRows>();
                    auto lockMode = lockEv->Record.GetLockMode();
                    UNIT_ASSERT_VALUES_EQUAL(lockMode, NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE);

                    if (evLockCounter == 1) {
                        blockedLocks.emplace_back(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRowsResult::EventType) {
                    ++evLockResultCounter;
                } else if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvRead::EventType) {
                    ++evReadCounter;
                    auto* readEv = ev->Get<NKikimr::TEvDataShard::TEvRead>();
                    auto lockMode = readEv->Record.GetLockMode();
                    UNIT_ASSERT_VALUES_EQUAL(lockMode, NKikimrDataEvents::PESSIMISTIC_NONE);
                } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                    ++evWriteCounter;
                    auto* writeEv = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                    auto lockMode = writeEv->Record.GetLockMode();
                    UNIT_ASSERT_VALUES_EQUAL(lockMode, NKikimrDataEvents::PESSIMISTIC_NONE);
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };

            auto saveObserver = runtime.SetObserverFunc(grab);
            Y_DEFER { runtime.SetObserverFunc(saveObserver); };

            {
                auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

                auto params = TParamsBuilder()
                    .AddParam("$w_id").Int32(1).Build()
                    .AddParam("$payment").Double(100.1).Build()
                    .Build();

                auto future1 = Kikimr->RunInThreadPool([&] {
                    return session1.ExecuteQuery(
                        R"(
                            DECLARE $w_id AS Int32;
                            DECLARE $payment AS Double;

                            UPDATE `/Root/warehouse`
                            SET W_YTD = W_YTD + $payment
                            WHERE W_ID = $w_id
                            RETURNING W_STREET_1, W_STREET_2, W_CITY, W_STATE, W_ZIP, W_NAME;
                        )",
                        NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW()), std::move(params)).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return evLockCounter == 1;
                    });
                    runtime.DispatchEvents(opts, TDuration::Seconds(30));

                    UNIT_ASSERT(evReadCounter == 1);
                    UNIT_ASSERT(evLockCounter == 1);
                }

                {
                    Kikimr->RunCall([&] {
                        auto session2 = client.GetSession().GetValueSync().GetSession();
                        auto it1 = session2.ExecuteQuery(
                            R"(
                                UPSERT INTO `/Root/warehouse` (W_ID, W_YTD, W_TAX, W_NAME, W_STREET_1, W_STREET_2, W_CITY, W_STATE, W_ZIP) VALUES
                                    (1, 1.0, 1.0, "changed", "changed", "changed", "changed", "changed", "changed");
                            )",
                            NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::ReadCommittedRW())).ExtractValueSync();
                        UNIT_ASSERT_C(it1.IsSuccess(), it1.GetIssues().ToString());

                        auto tx1 = it1.GetTransaction();
                        UNIT_ASSERT(tx1);
                        UNIT_ASSERT(tx1->IsActive());

                        auto commitResult = tx1->Commit().ExtractValueSync();
                        UNIT_ASSERT_C(commitResult.IsSuccess(), commitResult.GetIssues().ToString());
                    });
                    
                    UNIT_ASSERT(evReadCounter == 1);
                    UNIT_ASSERT(evLockCounter == 2);
                    UNIT_ASSERT(evLockResultCounter == 1);
                    UNIT_ASSERT(evWriteCounter == 2);
                }

                for(auto& ev : blockedLocks) {
                    runtime.Send(ev.release());
                }


                auto it1 = runtime.WaitFuture(future1);
                UNIT_ASSERT_C(it1.IsSuccess(), it1.GetIssues().ToString());
                TString output1 = FormatResultSetYson(it1.GetResultSet(0));
                CompareYson(output1, R"([[["changed"];["changed"];["changed"];["changed"];["changed"];["changed"]]])");

                UNIT_ASSERT(evReadCounter == 3);
                UNIT_ASSERT(evLockCounter == 3);
                UNIT_ASSERT(evLockResultCounter == 3);
                UNIT_ASSERT(evWriteCounter == 3);

                auto tx1 = it1.GetTransaction();
                UNIT_ASSERT(tx1);
                UNIT_ASSERT(tx1->IsActive());

                auto futureResult1 = Kikimr->RunInThreadPool([&] {
                    return tx1->Commit().ExtractValueSync();
                });
                auto commitResult1 = runtime.WaitFuture(futureResult1);
                UNIT_ASSERT_VALUES_EQUAL_C(commitResult1.GetStatus(), EStatus::SUCCESS, commitResult1.GetIssues().ToString());
            }
        }
    };

    Y_UNIT_TEST(TpccPaymentReturningConflict) {
        TpccPaymentReturningConflict tester;
        tester.SetIsOlap(false);
        tester.SetFillTables(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TDeadlockDetection : public TTableDataModificationTester {
    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.SetNodeCount(2);
        }
        
        void DoExecute() override {
            auto& runtime = *Kikimr->GetTestServer().GetRuntime();
            auto client = Kikimr->GetQueryClient();
            auto tableClient = Kikimr->GetTableClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            ui32 nodeForTable = runtime.GetNodeId(0);
            auto nodePinningObserver = runtime.AddObserver<TEvHive::TEvCreateTablet>([nodeForTable](TEvHive::TEvCreateTablet::TPtr& ev) {
                auto* msg = ev->Get();
                msg->Record.ClearAllowedNodeIDs();
                msg->Record.AddAllowedNodeIDs(nodeForTable);
            });

            {
                const TString createQuery1 = R"(
                    CREATE TABLE `/Root/KeyValue1` (
                        Key Uint64 NOT NULL,
                        Value Uint64 NOT NULL,
                        PRIMARY KEY (Key)
                    );
                )";
                auto result = Kikimr->RunCall([&] {
                    return tableClient.GetSession().GetValueSync().GetSession().ExecuteSchemeQuery(createQuery1).GetValueSync();
                });
                UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            }

            nodeForTable = runtime.GetNodeId(1);

            {
                const TString createQuery2 = R"(
                    CREATE TABLE `/Root/KeyValue2` (
                        Key Uint64 NOT NULL,
                        Value Uint64 NOT NULL,
                        PRIMARY KEY (Key)
                    );
                )";
                auto result = Kikimr->RunCall([&] {
                    return tableClient.GetSession().GetValueSync().GetSession().ExecuteSchemeQuery(createQuery2).GetValueSync();
                });
                UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            }

            nodePinningObserver.Remove();

            {
                auto result = Kikimr->RunCall([&] {
                    return session1.ExecuteQuery(Q_(R"(
                        UPSERT INTO `/Root/KeyValue1` (Key, Value) VALUES (1, 0);
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
                });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            {
                auto result = Kikimr->RunCall([&] {
                    return session1.ExecuteQuery(Q_(R"(
                        UPSERT INTO `/Root/KeyValue2` (Key, Value) VALUES (2, 0);
                    )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
                });
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            auto tx1 = Kikimr->RunCall([&] {
                auto result = session1.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KeyValue1` (Key, Value) VALUES (1, 1);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                return result.GetTransaction();
            });
            UNIT_ASSERT(tx1);

            auto tx2 = Kikimr->RunCall([&] {
                auto result = session2.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KeyValue2` (Key, Value) VALUES (2, 2);
                )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW())).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                return result.GetTransaction();
            });
            UNIT_ASSERT(tx2);

            auto future1 = Kikimr->RunInThreadPool([&] {
                return session1.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KeyValue2` (Key, Value) VALUES (2, 1);
                )"), TTxControl::Tx(*tx1)).ExtractValueSync();
            });

            auto future2 = Kikimr->RunInThreadPool([&] {
                return session2.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/KeyValue1` (Key, Value) VALUES (1, 2);
                )"), TTxControl::Tx(*tx2)).ExtractValueSync();
            });

            auto result1 = runtime.WaitFuture(future1);
            auto result2 = runtime.WaitFuture(future2);

            bool tx1Aborted = result1.GetStatus() == EStatus::ABORTED;
            bool tx2Aborted = result2.GetStatus() == EStatus::ABORTED;

            UNIT_ASSERT_C(tx1Aborted || tx2Aborted, "At least one transaction should be aborted due to deadlock");
            UNIT_ASSERT_C(!(tx1Aborted && tx2Aborted), "Only one transaction should be aborted, not both");

            if (tx1Aborted) {
                Cerr << "Transaction 1 aborted with status: " << result1.GetStatus() << Endl;
                Cerr << "Transaction 1 issues: " << result1.GetIssues().ToString() << Endl;
                UNIT_ASSERT_C(result1.GetIssues().ToString().contains("Deadlock"),
                              "Error message should contain 'Deadlock': " + result1.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
                
                auto commitResult = Kikimr->RunCall([&] { return tx2->Commit().ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());
            } else {
                Cerr << "Transaction 2 aborted with status: " << result2.GetStatus() << Endl;
                Cerr << "Transaction 2 issues: " << result2.GetIssues().ToString() << Endl;
                UNIT_ASSERT_C(result2.GetIssues().ToString().contains("Deadlock"),
                              "Error message should contain 'Deadlock': " + result2.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(result1.GetStatus(), EStatus::SUCCESS, result1.GetIssues().ToString());
                
                auto commitResult = Kikimr->RunCall([&] { return tx1->Commit().ExtractValueSync(); });
                UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());
            }

            auto verifyResult1 = Kikimr->RunCall([&] { return session1.ExecuteQuery(Q_(R"(
                SELECT Key, Value FROM `/Root/KeyValue1`;
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(verifyResult1.GetStatus(), EStatus::SUCCESS, verifyResult1.GetIssues().ToString());
            
            auto verifyResult2 = Kikimr->RunCall([&] { return session1.ExecuteQuery(Q_(R"(
                SELECT Key, Value FROM `/Root/KeyValue2`;
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(verifyResult2.GetStatus(), EStatus::SUCCESS, verifyResult2.GetIssues().ToString());
            
            auto resultSet1 = verifyResult1.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet1.RowsCount(), 1);
            
            TResultSetParser parser1(resultSet1);
            parser1.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(parser1.ColumnParser("Key").GetUint64(), 1u);
            ui64 key1Value = parser1.ColumnParser("Value").GetUint64();
            
            auto resultSet2 = verifyResult2.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet2.RowsCount(), 1);
            
            TResultSetParser parser2(resultSet2);
            parser2.TryNextRow();
            UNIT_ASSERT_VALUES_EQUAL(parser2.ColumnParser("Key").GetUint64(), 2u);
            ui64 key2Value = parser2.ColumnParser("Value").GetUint64();
            
            if (tx1Aborted) {
                UNIT_ASSERT_VALUES_EQUAL_C(key1Value, 2u, "KeyValue1 should have Value = 2 when Tx2 succeeded");
                UNIT_ASSERT_VALUES_EQUAL_C(key2Value, 2u, "KeyValue2 should have Value = 2 when Tx2 succeeded");
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(key1Value, 1u, "KeyValue1 should have Value = 1 when Tx1 succeeded");
                UNIT_ASSERT_VALUES_EQUAL_C(key2Value, 1u, "KeyValue2 should have Value = 1 when Tx1 succeeded");
            }
        }
    };

    Y_UNIT_TEST(TDeadlockDetectionOltp) {
        TDeadlockDetection tester;
        tester.SetIsOlap(false);
        tester.SetFillTables(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(StreamLookupLock_InFlightThrottle) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        auto* retrySettings = appConfig.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings();
        retrySettings->SetMaxRowsProcessingStreamLookup(1);
        retrySettings->SetMaxInFlightLocksStreamLookup(1);
        retrySettings->SetMaxShardRetries(100);
        retrySettings->SetMaxShardResolves(100);
        retrySettings->SetMaxTotalRetries(100);
        retrySettings->SetStartDelayMs(5);
        retrySettings->SetMaxDelayMs(10);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(true);
        settings.AppConfig = appConfig;
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/LockTest` (
                        Id Int64 NOT NULL,
                        Val String,
                        PRIMARY KEY (Id)
                    ) WITH (
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 1
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const size_t rowCount = 50;
        {
            TStringBuilder dml;
            dml << "REPLACE INTO `/Root/LockTest` (Id, Val) VALUES ";
            for (size_t i = 0; i < rowCount; ++i) {
                if (i) dml << ", ";
                dml << "(" << i << ", \"v" << i << "\")";
            }
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(dml), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        auto locksBefore = counters.SentLocks->Val();

        auto result = kikimr.RunCall([&] {
            return session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/LockTest` SET Val = "updated";
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
        });

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto locksAfter = counters.SentLocks->Val();
        auto evLockCounter = locksAfter - locksBefore;
 
        UNIT_ASSERT_VALUES_EQUAL_C(evLockCounter, 51,
            TStringBuilder() << "expected 51 lock requests, got " << evLockCounter);

        auto verify = kikimr.RunCall([&] {
            return session.ExecuteQuery(Q_(R"(
                SELECT COUNT(*) FROM `/Root/LockTest` WHERE Val == "updated";
            )"), TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(verify.GetStatus(), EStatus::SUCCESS, verify.GetIssues().ToString());
        CompareYson(TStringBuilder() << "[[" << rowCount << "u]]", FormatResultSetYson(verify.GetResultSet(0)));
    }

    Y_UNIT_TEST(StreamLookupLock_BytesQuotaExceeded) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        auto* retrySettings = appConfig.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings();
        retrySettings->SetMaxRowsProcessingStreamLookup(10000);
        retrySettings->SetMaxTotalBytesQuotaStreamLookup(100);
        retrySettings->SetMaxInFlightLocksStreamLookup(10000);
        retrySettings->SetMaxShardRetries(100);
        retrySettings->SetMaxShardResolves(100);
        retrySettings->SetMaxTotalRetries(100);
        retrySettings->SetStartDelayMs(5);
        retrySettings->SetMaxDelayMs(10);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(true);
        settings.AppConfig = appConfig;
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/LockTest` (
                        Id Int64 NOT NULL,
                        Val String,
                        PRIMARY KEY (Id)
                    ) WITH (
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 1
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const size_t rowCount = 20;
        const TString wideValue(200, 'x');
        {
            TStringBuilder dml;
            dml << "REPLACE INTO `/Root/LockTest` (Id, Val) VALUES ";
            for (size_t i = 0; i < rowCount; ++i) {
                if (i) dml << ", ";
                dml << "(" << i << ", \"" << wideValue << "\")";
            }
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(dml), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        auto locksBefore = counters.SentLocks->Val();
        auto quotaExceededBefore = counters.StreamLookupLockTotalQuotaBytesExceeded->Val();

        auto result = kikimr.RunCall([&] {
            return session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/LockTest` SET Val = "updated";
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
        });

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto locksAfter = counters.SentLocks->Val();
        auto evLockCounter = locksAfter - locksBefore;

        UNIT_ASSERT_VALUES_EQUAL_C(evLockCounter, 2,
            TStringBuilder() << "expected 2 lock requests, got " << evLockCounter);

        auto quotaExceededAfter = counters.StreamLookupLockTotalQuotaBytesExceeded->Val();
        UNIT_ASSERT_GT_C(quotaExceededAfter, quotaExceededBefore,
            TStringBuilder() << "expected StreamLookupLockTotalQuotaBytesExceeded to increase, "
            << "before=" << quotaExceededBefore << ", after=" << quotaExceededAfter);

        auto verify = kikimr.RunCall([&] {
            return session.ExecuteQuery(Q_(R"(
                SELECT COUNT(*) FROM `/Root/LockTest` WHERE Val == "updated";
            )"), TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(verify.GetStatus(), EStatus::SUCCESS, verify.GetIssues().ToString());
        CompareYson(TStringBuilder() << "[[" << rowCount << "u]]", FormatResultSetYson(verify.GetResultSet(0)));
    }

    Y_UNIT_TEST(StreamLookupLock_LockRetriesExceededRequeuesBatch) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        auto* retrySettings = appConfig.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings();
        retrySettings->SetMaxRowsProcessingStreamLookup(10000);
        retrySettings->SetMaxInFlightLocksStreamLookup(10);
        retrySettings->SetMaxShardRetries(1);
        retrySettings->SetMaxShardResolves(100);
        retrySettings->SetMaxTotalRetries(100);
        retrySettings->SetStartDelayMs(5);
        retrySettings->SetMaxDelayMs(10);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig = appConfig;
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/LockTest` (
                        Id Int64 NOT NULL,
                        Val String,
                        PRIMARY KEY (Id)
                    ) WITH (
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 1
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const size_t rowCount = 20;
        {
            TStringBuilder dml;
            dml << "REPLACE INTO `/Root/LockTest` (Id, Val) VALUES ";
            for (size_t i = 0; i < rowCount; ++i) {
                if (i) dml << ", ";
                dml << "(" << i << ", \"v" << i << "\")";
            }
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(dml), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        // Drop the first lock requests on the way to the datashard and reply with OVERLOADED
        // to exhaust the shard retry limit. The stream lookup actor must re-queue the dropped
        // batch after re-resolving the shards, otherwise the query never completes.
        // Note: only the inner TEvLockRows is dropped, not the TEvPipeCache::TEvForward wrapping
        // it, so the pipe to the shard is still established for the retried requests.
        constexpr size_t HijackBudget = 2;
        std::deque<std::pair<NActors::TActorId, ui64>> HijackedLocks;
        std::vector<std::pair<NActors::TActorId, ui64>> OpenHijacks;

        auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            if (ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                if (forward->Ev->Type() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType
                        && HijackedLocks.size() < HijackBudget) {
                    auto* lockEv = static_cast<NKikimr::NEvents::TDataEvents::TEvLockRows*>(forward->Ev.Get());
                    OpenHijacks.emplace_back(ev->Sender, lockEv->Record.GetRequestId());
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType
                    && HijackedLocks.size() < HijackBudget) {
                auto* lockEv = ev->Get<NKikimr::NEvents::TDataEvents::TEvLockRows>();
                const ui64 requestId = lockEv->Record.GetRequestId();
                for (auto it = OpenHijacks.begin(); it != OpenHijacks.end(); ++it) {
                    if (it->second == requestId) {
                        HijackedLocks.emplace_back(*it);
                        OpenHijacks.erase(it);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };

        auto saveObserver = runtime.SetObserverFunc(grab);
        Y_DEFER {
            runtime.SetObserverFunc(saveObserver);
        };

        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/LockTest` SET Val = "updated";
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
        });

        size_t sentReplies = 0;
        while (sentReplies < HijackBudget) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) {
                return HijackedLocks.size() > sentReplies;
            });
            runtime.DispatchEvents(opts, TDuration::Seconds(30));
            UNIT_ASSERT_C(HijackedLocks.size() > sentReplies, "lock request was not captured by the observer");

            const auto& [actorId, requestId] = HijackedLocks[sentReplies];
            auto result = MakeHolder<NEvents::TDataEvents::TEvLockRowsResult>(
                1, requestId, NKikimrDataEvents::TEvLockRowsResult::STATUS_OVERLOADED);
            runtime.Send(new NActors::IEventHandle(actorId, NActors::TActorId(), result.Release()));
            ++sentReplies;
        }

        auto result = runtime.WaitFuture(future);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto verify = kikimr.RunCall([&] {
            return session.ExecuteQuery(Q_(R"(
                SELECT COUNT(*) FROM `/Root/LockTest` WHERE Val == "updated";
            )"), TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(verify.GetStatus(), EStatus::SUCCESS, verify.GetIssues().ToString());
        CompareYson(TStringBuilder() << "[[" << rowCount << "u]]", FormatResultSetYson(verify.GetResultSet(0)));
    }

    Y_UNIT_TEST(BufferLock_RetryLimitExceededReresolvesShards) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        auto* retrySettings = appConfig.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings();
        retrySettings->SetMaxShardRetries(1);
        retrySettings->SetMaxShardResolves(100);
        retrySettings->SetMaxTotalRetries(100);
        retrySettings->SetStartDelayMs(5);
        retrySettings->SetMaxDelayMs(10);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig = appConfig;
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/LockTest` (
                        Id Int64 NOT NULL,
                        Val String,
                        PRIMARY KEY (Id)
                    ) WITH (
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 1
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const size_t rowCount = 10;
        {
            TStringBuilder dml;
            dml << "REPLACE INTO `/Root/LockTest` (Id, Val) VALUES ";
            for (size_t i = 0; i < rowCount; ++i) {
                if (i) dml << ", ";
                dml << "(" << i << ", \"v" << i << "\")";
            }
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(dml), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        const auto resolvesBefore = counters.IteratorsShardResolve->Val();

        // Drop two main-table lock requests from the buffer lock actor and deliver the
        // corresponding TEvDeliveryProblem so the per-request retry budget is exhausted.
        // The actor must re-resolve the shards and re-issue the row locks.
        constexpr size_t HijackBudget = 2;
        std::deque<std::pair<NActors::TActorId, ui64>> HijackedLocks;
        size_t BufferLockForwards = 0;

        auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            if (ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                if (forward->Ev->Type() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType
                        && runtime.FindActorName(ev->Sender) == "KQP_BUFFER_LOCK_ACTOR") {
                    ++BufferLockForwards;
                    if (HijackedLocks.size() < HijackBudget) {
                        HijackedLocks.emplace_back(ev->Sender, forward->TabletId);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        auto saveObserver = runtime.SetObserverFunc(grab);
        Y_DEFER { runtime.SetObserverFunc(saveObserver); };

        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/LockTest` SET Val = "updated";
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
        });

        size_t sentReplies = 0;
        while (sentReplies < HijackBudget) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) {
                return HijackedLocks.size() > sentReplies;
            });
            runtime.DispatchEvents(opts, TDuration::Seconds(30));
            UNIT_ASSERT_C(HijackedLocks.size() > sentReplies,
                "buffer lock request was not captured by the observer");

            const auto& [actorId, tabletId] = HijackedLocks[sentReplies];
            runtime.Send(NActors::IEventHandle::Create(actorId, NActors::TActorId(),
                NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(tabletId, true)));
            ++sentReplies;
        }

        auto result = runtime.WaitFuture(future);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_GE_C(BufferLockForwards, HijackBudget + 1,
            TStringBuilder() << "expected at least " << (HijackBudget + 1)
                << " buffer lock forwards (one after re-resolve), got " << BufferLockForwards);
        UNIT_ASSERT_GT_C(counters.IteratorsShardResolve->Val(), resolvesBefore,
            "expected shard re-resolve to happen for buffer lock actor");

        auto verify = kikimr.RunCall([&] {
            return session.ExecuteQuery(Q_(R"(
                SELECT COUNT(*) FROM `/Root/LockTest` WHERE Val == "updated";
            )"), TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(verify.GetStatus(), EStatus::SUCCESS, verify.GetIssues().ToString());
        CompareYson(TStringBuilder() << "[[" << rowCount << "u]]", FormatResultSetYson(verify.GetResultSet(0)));
    }

    Y_UNIT_TEST(BufferLock_ResolveLimitExceededFails) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        auto* retrySettings = appConfig.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings();
        retrySettings->SetMaxShardRetries(1);
        retrySettings->SetMaxShardResolves(1);
        retrySettings->SetMaxTotalRetries(100);
        retrySettings->SetStartDelayMs(5);
        retrySettings->SetMaxDelayMs(10);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig = appConfig;
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        {
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(R"(
                    CREATE TABLE `/Root/LockTest` (
                        Id Int64 NOT NULL,
                        Val String,
                        PRIMARY KEY (Id)
                    ) WITH (
                        AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                        AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 1,
                        UNIFORM_PARTITIONS = 1
                    );
                )"), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const size_t rowCount = 3;
        {
            TStringBuilder dml;
            dml << "REPLACE INTO `/Root/LockTest` (Id, Val) VALUES ";
            for (size_t i = 0; i < rowCount; ++i) {
                if (i) dml << ", ";
                dml << "(" << i << ", \"v" << i << "\")";
            }
            auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(Q_(dml), TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        const auto resolvesBefore = counters.IteratorsShardResolve->Val();

        // Drop every lock request from the buffer lock actor so locks never reach the
        // datashard. Each delivered TEvDeliveryProblem either exhausts the per-request
        // retry budget (triggering a shard re-resolve) or, once MaxShardResolves is
        // reached, terminates the query with UNAVAILABLE.
        std::deque<std::pair<NActors::TActorId, ui64>> HijackedLocks;

        auto grab = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            if (ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                if (forward->Ev->Type() == NKikimr::NEvents::TDataEvents::TEvLockRows::EventType
                        && runtime.FindActorName(ev->Sender) == "KQP_BUFFER_LOCK_ACTOR") {
                    HijackedLocks.emplace_back(ev->Sender, forward->TabletId);
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };

        auto saveObserver = runtime.SetObserverFunc(grab);
        Y_DEFER { runtime.SetObserverFunc(saveObserver); };

        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery(Q_(R"(
                UPDATE `/Root/LockTest` SET Val = "updated";
            )"), TTxControl::BeginTx(TTxSettings::ReadCommittedRW()).CommitTx()).ExtractValueSync();
        });

        size_t sentDps = 0;
        size_t idleRounds = 0;
        while (!future.HasValue() && idleRounds < 60) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) {
                return HijackedLocks.size() > sentDps;
            });
            runtime.DispatchEvents(opts, TDuration::MilliSeconds(500));
            if (HijackedLocks.size() > sentDps) {
                idleRounds = 0;
                const auto& [actorId, tabletId] = HijackedLocks[sentDps];
                runtime.Send(NActors::IEventHandle::Create(actorId, NActors::TActorId(),
                    NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(tabletId, true)));
                ++sentDps;
            } else {
                ++idleRounds;
            }
        }

        auto result = runtime.WaitFuture(future);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAVAILABLE,
            result.GetIssues().ToString());
        UNIT_ASSERT_GE_C(sentDps, 4,
            TStringBuilder() << "expected enough delivery problems to exhaust retries and resolve budget, got " << sentDps);
        UNIT_ASSERT_GE_C(counters.IteratorsShardResolve->Val() - resolvesBefore, 1,
            TStringBuilder() << "expected at least one dispatched shard resolve, got "
                << (counters.IteratorsShardResolve->Val() - resolvesBefore));
    }
}

} // namespace NKqp
} // namespace NKikimr
