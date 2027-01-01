#include "kqp_sink_common.h"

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

Y_UNIT_TEST_SUITE(KqpSnapshotIsolation) {
    Y_UNIT_TEST(SnapshotRWRequests) {
        auto kikimr = DefaultKikimrRunner();
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        const auto counters = kikimr.GetTestServer().GetRuntime()->GetAppData().Counters->GetSubgroup("counters", "kqp");
        const auto requests = counters->FindCounter("Isolation/SnapshotRW/Requests");
        UNIT_ASSERT(requests);
        const auto initial = requests->Val();

        auto begin = session.BeginTransaction(TTxSettings::SnapshotRW()).ExtractValueSync();
        UNIT_ASSERT_C(begin.IsSuccess(), begin.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(requests->Val(), initial + 1);

        const auto execute = [&](const std::string& query, const TTxControl& txControl) {
            auto result = session.ExecuteQuery(query, txControl).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        const std::string query = "SELECT * FROM `/Root/KeyValue` WHERE Key = 1u;";
        execute(query, TTxControl::Tx(begin.GetTransaction()).CommitTx());
        execute(query, TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx());
        UNIT_ASSERT_VALUES_EQUAL(requests->Val(), initial + 1);

        execute(query, TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx());
        UNIT_ASSERT_VALUES_EQUAL(requests->Val(), initial + 2);

        execute(R"(PRAGMA ydb.DefaultTxMode="SnapshotRW"; )" + query, TTxControl::NoTx());
        UNIT_ASSERT_VALUES_EQUAL(requests->Val(), initial + 3);
    }

    class TSimple : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();

            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
            }

            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/Test` (Group, Name, Comment)
                    VALUES (1U, "Paul", "Changed");
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            }

            {
                auto result = session1.ExecuteQuery(Q_(R"(
                    SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
                )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(R"([[[300u];["Changed"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    };

    Y_UNIT_TEST(TSimpleOltp) {
        TSimple tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TSimpleOlap) {
        TSimple tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TConflictWrite : public TTableDataModificationTester {
        std::string WriteOperation = "insert";

    public:
        TConflictWrite(const std::string& writeOperation) : WriteOperation(writeOperation) {}

    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            auto result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/KV`;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            result = session2.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/Test` (Group, Name, Comment, Amount)
                VALUES (1U, "Paul", "Changed Other", 100u);
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            if (WriteOperation == "insert") {
                result = session1.ExecuteQuery(Q_(R"(
                    INSERT INTO `/Root/Test` (Group, Name, Comment)
                    VALUES (1U, "Paul", "Changed");
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "upsert_partial") {
                result = session1.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/Test` (Group, Name, Comment)
                    VALUES (1U, "Paul", "Changed");
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "upsert_full") {
                result = session1.ExecuteQuery(Q_(R"(
                    UPSERT INTO `/Root/Test` (Group, Name, Comment, Amount)
                    VALUES (1U, "Paul", "Changed", 301ul);
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "replace") {
                result = session1.ExecuteQuery(Q_(R"(
                    REPLACE INTO `/Root/Test` (Group, Name, Comment)
                    VALUES (1U, "Paul", "Changed");
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "delete") {
                result = session1.ExecuteQuery(Q_(R"(
                    DELETE FROM `/Root/Test` WHERE Name == "Paul";
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "update") {
                result = session1.ExecuteQuery(Q_(R"(
                    UPDATE `/Root/Test` SET Amount = 101u WHERE Name == "Paul";
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "delete_on") {
                result = session1.ExecuteQuery(Q_(R"(
                    DELETE FROM `/Root/Test` ON (Group, Name) VALUES (1U, "Paul");
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else if (WriteOperation == "update_on") {
                result = session1.ExecuteQuery(Q_(R"(
                    UPDATE `/Root/Test` ON (Group, Name, Amount) VALUES (1U, "Paul", 101u);
                )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            } else {
                UNIT_ASSERT(false);
            }

            if (WriteOperation == "insert" && GetFillTables() && !GetIsOlap()) {
                // Both engines fail the insert and only name the fault differently. Datashard finds the key
                // already there at tx1's snapshot: constraint violation. Columnshard finds tx2's write and
                // "sees" it as a conflict. Snapshot isolation forbids write conflicts, so
                // either name fits.
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, WriteOperation << ": " << result.GetIssues().ToString());
            } else if (!GetFillTables() && (WriteOperation == "delete" || WriteOperation == "update")) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, WriteOperation << ": " << result.GetIssues().ToString());
            } else if (!GetFillTables() && (WriteOperation == "delete_on" || WriteOperation == "update_on") && !GetIsOlap()) {
                // Datashard cannot distinguish between delete/update and blind delete_on/update_on in SnapshotRW isolation
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, WriteOperation << ": " << result.GetIssues().ToString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, WriteOperation << ": " << result.GetIssues().ToString());
            }

            result = session2.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[[100u];["Changed Other"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST_QUAD(ConflictWrite, IsOlap, FillTables) {
        for (const std::string operation : {"insert", "upsert_partial", "upsert_full", "replace", "delete", "update", "delete_on", "update_on"}) {
            TConflictWrite tester(operation);
            tester.SetIsOlap(IsOlap);
            tester.SetFillTables(FillTables);
            tester.Execute();
        }
    }

    class TConflictReadWrite : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            auto result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test`;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            result = session2.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/Test` (Group, Name, Comment)
                VALUES (1U, "NOT Paul", "Changed Other");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session1.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/Test` (Group, Name, Comment)
                VALUES (1U, "Paul", "Changed");
            )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session2.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[[300u];["Changed"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST(TConflictReadWriteOltp) {
        TConflictReadWrite tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TConflictReadWriteOlap) {
        TConflictReadWrite tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TReadOnly : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            auto result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));

            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            result = session2.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/Test` (Group, Name, Comment)
                VALUES (1U, "Paul", "Changed Other");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
            )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[[300u];["None"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));

            result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul" ORDER BY Group, Name;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[[300u];["Changed Other"];1u;"Paul"]])", FormatResultSetYson(result.GetResultSet(0)));
        }
    };

    Y_UNIT_TEST(TReadOnlyOltp) {
        TReadOnly tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TReadOnlyOlap) {
        TReadOnly tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TSnapshotTwoInsert : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            {
                const TString insertQuery(Q1_(R"(
                    INSERT INTO `/Root/KV` (Key, Value) VALUES (4u, "test");
                    INSERT INTO `/Root/KV2` (Key, Value) VALUES (5u, "test");
                )"));

                std::vector<std::unique_ptr<IEventHandle>> writes;
                size_t evWriteCounter = 0;

                auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                    if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                        auto* evWrite = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                        UNIT_ASSERT(evWrite->Record.OperationsSize() <= 1);
                        if (evWrite->Record.OperationsSize() == 1) {
                            UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() != 0);
                            UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() != 0);
                        }

                        if (evWriteCounter++ == 1) {
                            writes.emplace_back(ev.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                };

                auto saveObserver = runtime.SetObserverFunc(grab);
                Y_DEFER {
                    runtime.SetObserverFunc(saveObserver);
                };

                auto future = Kikimr->RunInThreadPool([&]{
                    auto txc = NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()).CommitTx();
                    return session1.ExecuteQuery(insertQuery, txc).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return evWriteCounter == 2;
                    });
                    runtime.DispatchEvents(opts);
                    UNIT_ASSERT(evWriteCounter == 2);
                    UNIT_ASSERT(writes.size() == 1);
                }

                {
                    // Another request changes data
                    auto insetResult = Kikimr->RunCall([&]{
                        auto txc = NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SerializableRW()).CommitTx();
                        return session2.ExecuteQuery(insertQuery, txc).ExtractValueSync();
                    });

                    UNIT_ASSERT_VALUES_EQUAL_C(insetResult.GetStatus(), EStatus::SUCCESS, insetResult.GetIssues().ToString());
                }

                UNIT_ASSERT(evWriteCounter == 6);
                UNIT_ASSERT(writes.size() == 1);

                for(auto& ev: writes) {
                    runtime.Send(ev.release());
                }

                auto result = runtime.WaitFuture(future);
                // Must be ABORTED, not PRECONDTION_FAILED
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, result.GetIssues().ToString());
            }
        }
    };

    Y_UNIT_TEST(TSnapshotTwoInsertOlap) {
        TSnapshotTwoInsert tester;
        tester.SetIsOlap(true);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TSnapshotTwoInsertOltp) {
        TSnapshotTwoInsert tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TSnapshotTwoUpdate : public TTableDataModificationTester {
    public:
        bool UpdateAfterInsert = false;

    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            auto edgeActor = runtime.AllocateEdgeActor();

            const auto& describe = DescribeTable(
                 &Kikimr->GetTestServer(),
                edgeActor,
                "/Root/KV2");

            if (!UpdateAfterInsert) {
                const TString insertQuery(Q1_(R"(
                    INSERT INTO `/Root/KV2` (Key, Value) VALUES (4u, "test");
                )"));
                auto insetResult = Kikimr->RunCall([&]{
                    auto txc = NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()).CommitTx();
                    return session2.ExecuteQuery(insertQuery, txc).ExtractValueSync();
                });

                UNIT_ASSERT_VALUES_EQUAL_C(insetResult.GetStatus(), EStatus::SUCCESS, insetResult.GetIssues().ToString());
            }

            {
                const TString updateQuery(Q1_(R"(
                    UPDATE `/Root/KV2` ON (Key, Value) VALUES (4u, "test2");
                    UPDATE `/Root/KV` ON (Key, Value) VALUES (4u, "test2");
                )"));

                std::vector<std::unique_ptr<IEventHandle>> writes;
                size_t evWriteCounter = 0;
                size_t evWriteResultCounter = 0;

                auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                    if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                        ++evWriteCounter;
                        auto* evWrite = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                        UNIT_ASSERT(evWrite->Record.OperationsSize() <= 1);
                        if (evWrite->Record.OperationsSize() == 1) {
                            if (evWriteCounter <= 2) {
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() == 0);
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() == 0);
                            }

                            if (evWrite->Record.GetOperations()[0].GetTableId().GetTableId() == describe.GetPathId() && evWriteCounter <= 2) {
                                writes.emplace_back(ev.Release());
                                return TTestActorRuntime::EEventAction::DROP;
                            }
                        }
                        
                    } else if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWriteResult::EventType) {
                        ++evWriteResultCounter;
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                };

                auto saveObserver = runtime.SetObserverFunc(grab);
                Y_DEFER {
                    runtime.SetObserverFunc(saveObserver);
                };

                auto future = Kikimr->RunInThreadPool([&]{
                    auto txc = NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()).CommitTx();
                    return session1.ExecuteQuery(updateQuery, txc).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return evWriteCounter == 2 && evWriteResultCounter == 1;
                    });
                    runtime.DispatchEvents(opts);
                    UNIT_ASSERT(evWriteCounter == 2);
                    UNIT_ASSERT(evWriteResultCounter == 1);
                    UNIT_ASSERT(writes.size() == 1);
                }

                {
                    // Another request changes data
                    const TString insertQuery(Q1_(std::format(R"(
                        UPSERT INTO `{}` (Key, Value) VALUES (4u, "test");
                    )", UpdateAfterInsert ? "/Root/KV2" : "/Root/KV")));
                    auto insetResult = Kikimr->RunCall([&]{
                        auto txc = NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()).CommitTx();
                        return session2.ExecuteQuery(insertQuery, txc).ExtractValueSync();
                    });

                    UNIT_ASSERT_VALUES_EQUAL_C(insetResult.GetStatus(), EStatus::SUCCESS, insetResult.GetIssues().ToString());
                }

                UNIT_ASSERT(evWriteCounter == (GetIsOlap() ? 4 : 3));
                UNIT_ASSERT(writes.size() == 1);

                for(auto& ev: writes) {
                    runtime.Send(ev.release());
                }

                auto result = runtime.WaitFuture(future);
                // Tx was write only, so it is executed with snapshot timestamp = commit timestamp, like serializable.
                UNIT_ASSERT_VALUES_EQUAL_C(
                    result.GetStatus(),
                    GetIsOlap()
                        ? (UpdateAfterInsert ? EStatus::SUCCESS : EStatus::ABORTED)
                        : EStatus::SUCCESS, result.GetIssues().ToString());
            }
        }
    };

    Y_UNIT_TEST_TWIN(TSnapshotTwoUpdateOlap, UpdateAfterInsert) {
        TSnapshotTwoUpdate tester;
        tester.SetIsOlap(true);
        tester.SetUseRealThreads(false);
        tester.SetFillTables(false);
        tester.UpdateAfterInsert = UpdateAfterInsert;
        tester.Execute();
    }

    Y_UNIT_TEST_TWIN(TSnapshotTwoUpdateOltp, UpdateAfterInsert) {
        TSnapshotTwoUpdate tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.SetFillTables(false);
        tester.UpdateAfterInsert = UpdateAfterInsert;
        tester.Execute();
    }

    class TReadOwnChanges : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();

            // tx1 reads KV2
            auto result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/KV2`;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([])", FormatResultSetYson(result.GetResultSet(0)));
            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            // tx1 upserts a row
            result = session1.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/KV2` (Key, Value)
                VALUES (1U, "val1");
            )"), TTxControl::Tx(*tx1)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            // tx1 reads KV2 and sees the row
            result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/KV2`;
            )"), TTxControl::Tx(*tx1)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(R"([[1u;["val1"]]])", FormatResultSetYson(result.GetResultSet(0)));
            tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            // tx1 commits
            result = tx1->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(TReadOwnChangesOltp) {
        TReadOwnChanges tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TReadOwnChangesOlap) {
        TReadOwnChanges tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }

    class TPragmaSetting : public TTableDataModificationTester {
    public:
        TPragmaSetting(std::string isolation)
            : Isolation(isolation) {}

    private:
        std::string Isolation;

    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            {
                std::vector<std::unique_ptr<IEventHandle>> writes;
                size_t evWriteCounter = 0;

                auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                    if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                        auto* evWrite = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                        UNIT_ASSERT(evWrite->Record.OperationsSize() <= 1);
                        if (evWrite->Record.OperationsSize() == 1 && evWriteCounter == 0) {
                            if (Isolation == "SnapshotRW" || GetIsOlap()) {
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() != 0);
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() != 0);
                            } else {
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() == 0);
                                UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() == 0);
                            }

                            ++evWriteCounter;
                            writes.emplace_back(ev.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                };

                auto saveObserver = runtime.SetObserverFunc(grab);
                Y_DEFER {
                    runtime.SetObserverFunc(saveObserver);
                };

                auto future = Kikimr->RunInThreadPool([&]{
                    return session1.ExecuteQuery(std::format(R"(
                        PRAGMA ydb.DefaultTxMode="{}";

                        SELECT * FROM `/Root/KV`;

                        UPSERT INTO `/Root/KV2` (Key, Value)
                        VALUES (1, "1");
                    )", Isolation), TTxControl::NoTx()).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return evWriteCounter == 1;
                    });
                    runtime.DispatchEvents(opts);
                    UNIT_ASSERT(!GetIsOlap() || evWriteCounter == 1);
                    UNIT_ASSERT(writes.size() == 1);
                }

                {
                    // Another request changes data
                    auto insetResult = Kikimr->RunCall([&]{
                        return session2.ExecuteQuery(std::format(R"(
                            PRAGMA ydb.DefaultTxMode="{}";

                            SELECT * FROM `/Root/KV2`;

                            UPSERT INTO `/Root/KV2` (Key, Value)
                            VALUES (1, "other");
                        )", Isolation), TTxControl::NoTx()).ExtractValueSync();
                    });

                    UNIT_ASSERT_VALUES_EQUAL_C(insetResult.GetStatus(), EStatus::SUCCESS, insetResult.GetIssues().ToString());
                }

                UNIT_ASSERT(writes.size() == 1);

                for(auto& ev: writes) {
                    runtime.Send(ev.release());
                }

                {
                    auto result = runtime.WaitFuture(future);
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        Isolation == "SnapshotRW" ? EStatus::ABORTED : EStatus::SUCCESS,
                        result.GetIssues().ToString());
                }
            }
        }
    };

    Y_UNIT_TEST_TWIN(TPragmaSettingOltp, IsSnapshotIsolation) {
        TPragmaSetting tester(IsSnapshotIsolation ? "SnapshotRW" : "SerializableRW");
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    Y_UNIT_TEST_TWIN(TPragmaSettingOlap, IsSnapshotIsolation) {
        TPragmaSetting tester(IsSnapshotIsolation ? "SnapshotRW" : "SerializableRW");
        tester.SetIsOlap(true);
        tester.SetUseRealThreads(false);
        tester.Execute();
    }

    class TUniqueSecondaryIndex : public TTableDataModificationTester {
    public:
        bool EnableIndexStreamWrite = false;

    protected:
        void Setup(TKikimrSettings& settings) override {
            settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);
        }

        void DoExecute() override {
            {
                auto client = Kikimr->GetTableClient();
                auto session = client.CreateSession().GetValueSync().GetSession();

                auto tableBuilder = client.GetTableBuilder();
                tableBuilder
                    .AddNullableColumn("Key", EPrimitiveType::String)
                    .AddNullableColumn("Value", EPrimitiveType::String);
                tableBuilder.SetPrimaryKeyColumns(std::vector<std::string>{"Key"});
                tableBuilder.AddUniqueSecondaryIndex("IndexUniq", {"Value"});
                auto result = session.CreateTable("/Root/TestTable", tableBuilder.Build()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            }

            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            auto result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/TestTable`;
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            result = session2.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/TestTable` (Key, Value)
                VALUES ("key", "value");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session1.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/TestTable` (Key, Value)
                VALUES ("other key", "value");
            )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST_TWIN(TUniqueSecondaryIndexOltp, EnableIndexStreamWrite) {
        TUniqueSecondaryIndex tester;
        tester.EnableIndexStreamWrite = EnableIndexStreamWrite;
        tester.SetIsOlap(false);
        tester.SetFillTables(false);
        tester.Execute();
    }

    class TUniqueSecondaryWriteIndex : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            {
                auto client = Kikimr->GetTableClient();
                auto session = client.CreateSession().GetValueSync().GetSession();

                auto tableBuilder = client.GetTableBuilder();
                tableBuilder
                    .AddNullableColumn("Key", EPrimitiveType::String)
                    .AddNullableColumn("Value", EPrimitiveType::String);
                tableBuilder.SetPrimaryKeyColumns(std::vector<std::string>{"Key"});
                tableBuilder.AddUniqueSecondaryIndex("IndexUniq", {"Value"});
                auto result = session.CreateTable("/Root/TestTable", tableBuilder.Build()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            }

            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            auto result = session1.ExecuteQuery(Q_(R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/TestTable` (Key, Value)
                VALUES ("other key", "value");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);

            result = session2.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/TestTable` (Key, Value)
                VALUES ("key", "value");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/TestTable`;
            )"), TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(TUniqueSecondaryWriteIndexOltp) {
        TUniqueSecondaryWriteIndex tester;
        tester.SetIsOlap(false);
        tester.SetFillTables(false);
        tester.Execute();
    }

    template <class TWrites>
    void CheckSnapshotIndexBackfill(bool streamWrite, const TString& addIndex, TWrites writes, const TString& expected) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(streamWrite);
        settings.FeatureFlags.SetEnableAddUniqueIndex(true);
        settings.FeatureFlags.SetEnableOnlineAddUniqueIndex(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        const auto execute = [&](const TString& sql, const TTxControl& tx = TTxControl::NoTx()) {
            auto result = runtime.WaitFuture(session.ExecuteQuery(sql, tx, NoRetryExecuteQuerySettings()));
            AssertSuccessResult(result);
            return result;
        };
        execute(R"(
            CREATE TABLE TestTable (
                K1 Uint64 NOT NULL, K2 Uint64 NOT NULL, Tag Uint64 NOT NULL,
                PRIMARY KEY (K1, K2)
            ) WITH (PARTITION_AT_KEYS = ((2)));
        )");
        execute("INSERT INTO TestTable (K1, K2, Tag) VALUES (1u, 1u, 10u), (2u, 2u, 20u);");

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> backfill(runtime);
        Y_DEFER { backfill.Stop().Unblock(); };
        auto build = client.ExecuteQuery(addIndex, TTxControl::NoTx(), NoRetryExecuteQuerySettings());
        runtime.WaitFor("index backfill", [&] {
            return !backfill.empty() || build.HasValue() || build.HasException();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(!backfill.empty(), build.GetValueSync().GetIssues().ToString());
        writes(execute, client, runtime);
        backfill.Stop().Unblock();
        AssertSuccessResult(runtime.WaitFuture(build));

        const auto rows = execute("SELECT K1, K2, Tag FROM TestTable ORDER BY K1, K2;");
        CompareYson(expected, FormatResultSetYson(rows.GetResultSet(0)));
        const auto index = execute(R"(
            SELECT COALESCE(K1, 0ul), COALESCE(K2, 0ul), COALESCE(Tag, 0ul)
            FROM `/Root/TestTable/idx/indexImplTable` ORDER BY K1, K2;
        )");
        CompareYson(expected, FormatResultSetYson(index.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(SnapshotErasesDuringIndexBackfill, StreamWrite) {
        CheckSnapshotIndexBackfill(StreamWrite, "ALTER TABLE TestTable ADD INDEX idx GLOBAL SYNC ON (Tag);",
            [](const auto& execute, auto&, auto&) {
                const auto snapshot = TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx();
                execute("DELETE FROM TestTable WHERE K1 = 1u AND K2 = 1u;", snapshot);
                execute("UPDATE TestTable SET Tag = 30u WHERE K1 = 2u AND K2 = 2u;", snapshot);
            }, "[[2u;2u;30u]]");
    }

    const char* AddIndexOnK2(bool unique) {
        return unique
            ? "ALTER TABLE TestTable ADD INDEX idx GLOBAL UNIQUE ON (K2) COVER (Tag);"
            : "ALTER TABLE TestTable ADD INDEX idx GLOBAL SYNC ON (K2) COVER (Tag);";
    }

    Y_UNIT_TEST_QUAD(SnapshotDeleteOnDuringIndexBackfill, StreamWrite, Unique) {
        CheckSnapshotIndexBackfill(StreamWrite, AddIndexOnK2(Unique),
            [](const auto& execute, TQueryClient& client, TTestActorRuntime& runtime) {
                const auto snapshot = execute("SELECT K1 FROM TestTable WHERE K1 = 3u AND K2 = 3u;",
                    TTxControl::BeginTx(TTxSettings::SnapshotRW()));
                UNIT_ASSERT_VALUES_EQUAL(snapshot.GetResultSet(0).RowsCount(), 0u);
                auto tx = snapshot.GetTransaction();
                UNIT_ASSERT(tx);

                // Only the first key exists in the snapshot. The concurrent insert must survive.
                AssertSuccessResult(runtime.WaitFuture(client.ExecuteQuery(
                    "INSERT INTO TestTable (K1, K2, Tag) VALUES (3u, 3u, 30u);",
                    TTxControl::NoTx(), NoRetryExecuteQuerySettings())));
                execute("DELETE FROM TestTable ON (K1, K2) VALUES (1u, 1u), (3u, 3u);",
                    TTxControl::Tx(*tx).CommitTx());
            }, "[[2u;2u;20u];[3u;3u;30u]]");
    }

    Y_UNIT_TEST_QUAD(SnapshotUpdateOnCoverDuringIndexBackfill, StreamWrite, Unique) {
        CheckSnapshotIndexBackfill(StreamWrite, AddIndexOnK2(Unique),
            [](const auto& execute, auto&, auto&) {
                execute("UPDATE TestTable ON (K1, K2, Tag) VALUES (1u, 1u, 11u), (2u, 3u, 33u);",
                    TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx());
            }, "[[1u;1u;11u];[2u;2u;20u]]");
    }

    Y_UNIT_TEST_QUAD(SnapshotDeleteOnAcrossShardsDuringIndexBackfill, StreamWrite, Unique) {
        CheckSnapshotIndexBackfill(StreamWrite, AddIndexOnK2(Unique),
            [](const auto& execute, TQueryClient& client, TTestActorRuntime& runtime) {
                TBlockEvents<TEvDataShard::TEvRead> reads(runtime, [](const auto& ev) {
                    return ev->Get()->Record.GetLockMode() == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION;
                });
                auto remove = client.ExecuteQuery(
                    "DELETE FROM TestTable ON (K1, K2) VALUES (1u, 3u), (2u, 4u);",
                    TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx(), NoRetryExecuteQuerySettings());
                runtime.WaitFor("both shard lookups", [&] {
                    return reads.size() == 2 || remove.HasValue() || remove.HasException();
                }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(reads.size(), 2u);
                UNIT_ASSERT_UNEQUAL(reads.front()->GetRecipientRewrite(), reads.back()->GetRecipientRewrite());

                // Let one shard report a miss, then insert both keys atomically before the other shard reads.
                TBlockEvents<TEvDataShard::TEvReadResult> replies(runtime, [reader = reads.front()->Sender](const auto& ev) {
                    return ev->GetRecipientRewrite() == reader;
                });
                reads.Stop().Unblock(1);
                runtime.WaitFor("first shard lookup result", [&] { return !replies.empty(); }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetRowCount(), 0u);
                replies.Stop().Unblock();
                execute("INSERT INTO TestTable (K1, K2, Tag) VALUES (1u, 3u, 30u), (2u, 4u, 40u);");
                reads.Unblock();
                AssertSuccessResult(runtime.WaitFuture(remove));
            }, "[[1u;1u;10u];[1u;3u;30u];[2u;2u;20u];[2u;4u;40u]]");
    }

    class TUpdateOrDeleteOnSnapshotCheck : public TTableDataModificationTester {
    public:
        YDB_ACCESSOR(bool, IsUpdate, true);

    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            {
                std::vector<std::unique_ptr<IEventHandle>> writes;

                auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                    if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                        auto* evWrite = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                        UNIT_ASSERT(evWrite->Record.OperationsSize() <= 1);
                        if (evWrite->Record.OperationsSize() == 1
                                && (evWrite->Record.GetOperations()[0].GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE
                                    || evWrite->Record.GetOperations()[0].GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE)) {
                            
                            UNIT_ASSERT(evWrite->Record.GetLockMode() == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
                            UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() != 0);
                            UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() != 0);

                            writes.emplace_back(ev.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                };

                auto saveObserver = runtime.SetObserverFunc(grab);
                Y_DEFER {
                    runtime.SetObserverFunc(saveObserver);
                };

                // no writes (/Root/KV is empty) => tx commits successfully
                auto future = Kikimr->RunInThreadPool([&]{
                    return session1.ExecuteQuery(std::format(R"(
                        PRAGMA ydb.DefaultTxMode="SnapshotRW";

                        SELECT * FROM `/Root/KV`;

                        {}
                    )", GetIsUpdate()
                        ? R"(UPDATE `/Root/KV` ON (Key, Value) VALUES (1u, "one");)"
                        : R"(DELETE FROM `/Root/KV` ON (Key) VALUES (1u);)"),
                        TTxControl::NoTx()).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return writes.size() == 1;
                    });
                    runtime.DispatchEvents(opts);
                    UNIT_ASSERT(writes.size() == 1);
                }

                {
                    // Another request changes data
                    auto insetResult = Kikimr->RunCall([&]{
                        return session2.ExecuteQuery(R"(
                            PRAGMA ydb.DefaultTxMode="SnapshotRW";

                            UPSERT INTO `/Root/KV` (Key, Value) VALUES (1u, "two");
                        )", TTxControl::NoTx()).ExtractValueSync();
                    });

                    UNIT_ASSERT_VALUES_EQUAL_C(insetResult.GetStatus(), EStatus::SUCCESS, insetResult.GetIssues().ToString());
                }

                UNIT_ASSERT(writes.size() == 1);

                for(auto& ev: writes) {
                    runtime.Send(ev.release());
                }

                {
                    auto result = runtime.WaitFuture(future);
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        GetIsOlap() ? EStatus::ABORTED : EStatus::SUCCESS, // Must be EStatus::SUCCESS
                        result.GetIssues().ToString());
                }
            }
        }
    };

    Y_UNIT_TEST_TWIN(TUpdateOrDeleteOnSnapshotCheckOltp, IsUpdate) {
        TUpdateOrDeleteOnSnapshotCheck tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.SetFillTables(false);
        tester.SetIsUpdate(IsUpdate);
        tester.Execute();
    }

    Y_UNIT_TEST_TWIN(TUpdateOrDeleteOnSnapshotCheckOlap, IsUpdate) {
        TUpdateOrDeleteOnSnapshotCheck tester;
        tester.SetIsOlap(true);
        tester.SetUseRealThreads(false);
        tester.SetFillTables(false);
        tester.SetIsUpdate(IsUpdate);
        tester.Execute();
    }

    class TUpdateOrDeleteOnLocks : public TTableDataModificationTester {
    public:
        YDB_ACCESSOR(bool, IsUpdate, true);

    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            auto session2 = Kikimr->RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

            auto& runtime = *Kikimr->GetTestServer().GetRuntime();

            {
                std::vector<std::unique_ptr<IEventHandle>> writes;
                bool hasWrite = false;
                auto grab = [&](TAutoPtr<IEventHandle> &ev) -> auto {
                    if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWrite::EventType) {
                        auto* evWrite = ev->Get<NKikimr::NEvents::TDataEvents::TEvWrite>();
                        UNIT_ASSERT(evWrite->Record.OperationsSize() <= 1);

                        // Data
                        if (evWrite->Record.OperationsSize() == 1
                                && (evWrite->Record.GetOperations()[0].GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE
                                    || evWrite->Record.GetOperations()[0].GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE)) {
                            
                            hasWrite = true;
                            UNIT_ASSERT(evWrite->Record.GetLockMode() == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
                            UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetStep() != 0);
                            UNIT_ASSERT(evWrite->Record.GetMvccSnapshot().GetTxId() != 0);
                            return TTestActorRuntime::EEventAction::PROCESS;
                        }

                        // Commit
                        if (writes.empty() && evWrite->Record.OperationsSize() == 0) {
                            // ColumnShard doesn't need info about snapshot/lockmode for PREPARE/COMMIT
                            UNIT_ASSERT(GetIsOlap() || evWrite->Record.GetLockMode() == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
                            UNIT_ASSERT(GetIsOlap() || evWrite->Record.GetMvccSnapshot().GetStep() != 0);
                            UNIT_ASSERT(GetIsOlap() || evWrite->Record.GetMvccSnapshot().GetTxId() != 0);

                            writes.emplace_back(ev.Release());
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }

                    return TTestActorRuntime::EEventAction::PROCESS;
                };

                auto saveObserver = runtime.SetObserverFunc(grab);
                Y_DEFER {
                    runtime.SetObserverFunc(saveObserver);
                };

                // no writes (/Root/KV is empty) => tx commits successfully
                auto future = Kikimr->RunInThreadPool([&]{
                    return session1.ExecuteQuery(std::format(R"(
                        PRAGMA ydb.DefaultTxMode="SnapshotRW";

                        {}

                        -- force flush writes
                        SELECT * FROM `/Root/KV`;
                    )", GetIsUpdate()
                        ? R"(UPDATE `/Root/KV` ON (Key, Value) VALUES (1u, "one");)"
                        : R"(DELETE FROM `/Root/KV` ON (Key) VALUES (1u);)"),
                        TTxControl::NoTx()).ExtractValueSync();
                });

                {
                    TDispatchOptions opts;
                    opts.FinalEvents.emplace_back([&](IEventHandle&) {
                        return writes.size() == 1;
                    });
                    runtime.DispatchEvents(opts);
                    UNIT_ASSERT(writes.size() == 1);
                    UNIT_ASSERT(hasWrite);
                }

                {
                    // Another request changes data
                    auto insetResult = Kikimr->RunCall([&]{
                        return session2.ExecuteQuery(R"(
                            PRAGMA ydb.DefaultTxMode="SnapshotRW";

                            UPSERT INTO `/Root/KV` (Key, Value) VALUES (1u, "two");
                        )", TTxControl::NoTx()).ExtractValueSync();
                    });

                    UNIT_ASSERT_VALUES_EQUAL_C(insetResult.GetStatus(), EStatus::SUCCESS, insetResult.GetIssues().ToString());
                }

                UNIT_ASSERT(writes.size() == 1);

                for(auto& ev: writes) {
                    runtime.Send(ev.release());
                }

                {
                    auto result = runtime.WaitFuture(future);
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        result.GetStatus(),
                        GetIsOlap() ? EStatus::ABORTED : EStatus::SUCCESS, // Must be EStatus::SUCCESS
                        result.GetIssues().ToString());
                }
            }
        }
    };

    Y_UNIT_TEST_TWIN(TUpdateOrDeleteOnLocksOltp, IsUpdate) {
        TUpdateOrDeleteOnLocks tester;
        tester.SetIsOlap(false);
        tester.SetUseRealThreads(false);
        tester.SetFillTables(false);
        tester.SetIsUpdate(IsUpdate);
        tester.Execute();
    }

    Y_UNIT_TEST_TWIN(TUpdateOrDeleteOnLocksOlap, IsUpdate) {
        TUpdateOrDeleteOnLocks tester;
        tester.SetIsOlap(true);
        tester.SetUseRealThreads(false);
        tester.SetFillTables(false);
        tester.SetIsUpdate(IsUpdate);
        tester.Execute();
    }

    class TBrokenLocksReadAfterUpsert : public TTableDataModificationTester {
    protected:
        void DoExecute() override {
            auto client = Kikimr->GetQueryClient();
            auto session1 = client.GetSession().GetValueSync().GetSession();
            auto session2 = client.GetSession().GetValueSync().GetSession();

            auto result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul";
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            auto tx1 = result.GetTransaction();
            UNIT_ASSERT(tx1);
            UNIT_ASSERT(tx1->IsActive());

            result = session1.ExecuteQuery(Q_(R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/Test` (Group, Name, Comment)
                VALUES (1U, "Paul", "Changed");
            )"), TTxControl::Tx(*tx1)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session2.ExecuteQuery(Q_(R"(
                UPSERT INTO `/Root/Test` (Group, Name, Comment)
                VALUES (1U, "Paul", "Changed Other");
            )"), TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            result = session1.ExecuteQuery(Q_(R"(
                SELECT * FROM `/Root/Test` WHERE Name == "Paul";
            )"), TTxControl::Tx(*tx1)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, result.GetIssues().ToString());
        }
    };

    Y_UNIT_TEST(TBrokenLocksReadAfterUpsertOltp) {
        TBrokenLocksReadAfterUpsert tester;
        tester.SetIsOlap(false);
        tester.Execute();
    }

    Y_UNIT_TEST(TBrokenLocksReadAfterUpsertOlap) {
        TBrokenLocksReadAfterUpsert tester;
        tester.SetIsOlap(true);
        tester.Execute();
    }
}

} // namespace NKqp
} // namespace NKikimr
